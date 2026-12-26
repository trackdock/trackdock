//! Unified SeaORM `MetadataStore` supporting both SQLite (L0) and PostgreSQL (L1+)
//! through a single set of strongly-typed entities and parameterized ORM queries.

pub mod entities;

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::Utc;
use sea_orm::sea_query::OnConflict;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseConnection, DbErr, EntityTrait, PaginatorTrait,
    QueryFilter, QueryOrder, QuerySelect, Set, SqlxPostgresConnector, SqlxSqliteConnector,
    TransactionTrait,
};
use serde_json::{json, Value};
use trackdock_core::{
    slugify, with_random_suffix, AdminOrgSummary, AdminOrgUpdate, AdminUserOrgRef,
    AdminUserSummary, AdminUserUpdate, AlertDeliveryRecord, AlertRuleRecord, ChartReportRecord,
    ClientMode, ClientRecord, CreatedClient, DashboardRecord, EventClaim, InstanceSettings,
    LinkOAuthResult, MetadataStore, OrgInviteRecord, OrgMemberRecord, OrgMembershipSummary,
    OrgRole, OrganizationRecord, PaymentWebhookProvider, ProjectGscConnectionRecord,
    ProjectPaymentWebhookRecord, ProjectRecord, ProjectSettings, ProjectType, ProjectWidgetRecord, ShareLinkRecord,
    TrackdockError, TrackdockResult, UserOAuthAccountRecord, UserRecord, WidgetOptions,
    WidgetType,
};
use trackdock_ingest::hash_secret;
use uuid::Uuid;

use crate::entities::{
    alert_deliveries, alert_rules, analytics_groups, chart_reports, clients, dashboards,
    event_receipts, org_invitations, org_members, organizations, project_gsc_connections,
    project_payment_webhooks, project_widgets, projects, share_links, system_state,
    user_oauth_accounts, users,
};

fn role_rank(role: OrgRole) -> u8 {
    match role {
        OrgRole::Read => 1,
        OrgRole::Write => 2,
        OrgRole::Admin => 3,
        OrgRole::Owner => 4,
    }
}

fn to_user_record(u: users::Model) -> UserRecord {
    UserRecord {
        id: u.id,
        email: u.email,
        name: u.name,
        is_instance_admin: u.is_instance_admin,
        disabled_at_ms: u.disabled_at,
        created_at_ms: u.created_at,
    }
}

fn to_user_oauth_account_record(m: user_oauth_accounts::Model) -> UserOAuthAccountRecord {
    UserOAuthAccountRecord {
        id: m.id,
        user_id: m.user_id,
        provider: m.provider,
        provider_user_id: m.provider_user_id,
        provider_email: m.provider_email,
        provider_username: m.provider_username,
        created_at_ms: m.created_at,
        updated_at_ms: m.updated_at,
    }
}

async fn insert_user(
    db: &impl sea_orm::ConnectionTrait,
    email: &str,
    name: &str,
    password_hash: &str,
    is_instance_admin: bool,
) -> TrackdockResult<UserRecord> {
    let id = Uuid::now_v7();
    let now = Utc::now().timestamp_millis();
    let normalized_email = email.trim().to_ascii_lowercase();
    let inserted = users::ActiveModel {
        id: Set(id),
        email: Set(normalized_email),
        name: Set(name.to_string()),
        password_hash: Set(password_hash.to_string()),
        is_instance_admin: Set(is_instance_admin),
        disabled_at: Set(None),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(db)
    .await
    .map_err(|e| {
        let msg = e.to_string();
        if msg.contains("UNIQUE") || msg.contains("duplicate key") {
            TrackdockError::InvalidInput("email is already registered".into())
        } else {
            map_db(e)
        }
    })?;

    Ok(to_user_record(inserted))
}

async fn write_member(
    db: &impl sea_orm::ConnectionTrait,
    org_id: Uuid,
    user_id: Uuid,
    role: OrgRole,
) -> TrackdockResult<()> {
    let now = Utc::now().timestamp_millis();
    org_members::Entity::insert(org_members::ActiveModel {
        org_id: Set(org_id),
        user_id: Set(user_id),
        role: Set(role.as_str().to_string()),
        created_at: Set(now),
    })
    .on_conflict(
        OnConflict::columns([org_members::Column::OrgId, org_members::Column::UserId])
            .update_column(org_members::Column::Role)
            .to_owned(),
    )
    .exec(db)
    .await
    .map_err(map_db)?;
    Ok(())
}

async fn lock_membership(
    tx: &sea_orm::DatabaseTransaction,
    org_id: Uuid,
    user_id: Uuid,
    may_remove_owner: bool,
) -> TrackdockResult<Option<OrgRole>> {
    // Serialize changes to different owners of the same organization before counting them.
    organizations::Entity::update_many()
        .col_expr(
            organizations::Column::UpdatedAt,
            sea_orm::sea_query::Expr::value(Utc::now().timestamp_millis()),
        )
        .filter(organizations::Column::Id.eq(org_id))
        .exec(tx)
        .await
        .map_err(map_db)?;
    let existing = org_members::Entity::find_by_id((org_id, user_id))
        .one(tx)
        .await
        .map_err(map_db)?
        .map(|m| parse_org_role(&m.role))
        .transpose()?;
    if existing == Some(OrgRole::Owner)
        && may_remove_owner
        && org_members::Entity::find()
            .filter(org_members::Column::OrgId.eq(org_id))
            .filter(org_members::Column::Role.eq("owner"))
            .count(tx)
            .await
            .map_err(map_db)?
            <= 1
    {
        return Err(TrackdockError::InvalidInput(
            "cannot remove the last owner".into(),
        ));
    }
    Ok(existing)
}

async fn join_invite(
    tx: &sea_orm::DatabaseTransaction,
    inv: &OrgInviteRecord,
    user: &UserRecord,
) -> TrackdockResult<OrgRole> {
    let current = lock_membership(tx, inv.org_id, user.id, false).await?;
    let now = Utc::now().timestamp_millis();
    let claimed = org_invitations::Entity::update_many()
        .col_expr(
            org_invitations::Column::AcceptedAt,
            sea_orm::sea_query::Expr::value(now),
        )
        .filter(org_invitations::Column::Id.eq(inv.id))
        .filter(org_invitations::Column::OrgId.eq(inv.org_id))
        .filter(org_invitations::Column::Email.eq(&user.email))
        .filter(org_invitations::Column::Role.eq(inv.role.as_str()))
        .filter(org_invitations::Column::AcceptedAt.is_null())
        .filter(org_invitations::Column::ExpiresAt.gt(now))
        .exec(tx)
        .await
        .map_err(map_db)?;
    if claimed.rows_affected != 1 {
        return Err(TrackdockError::InvalidInput(
            "invalid, expired or used invitation".into(),
        ));
    }
    if let Some(role) = current.filter(|r| role_rank(*r) >= role_rank(inv.role)) {
        return Ok(role);
    }
    write_member(tx, inv.org_id, user.id, inv.role).await?;
    Ok(inv.role)
}

async fn initialize_state(
    db: &impl sea_orm::ConnectionTrait,
    key: &str,
    value: &str,
) -> TrackdockResult<()> {
    system_state::Entity::insert(system_state::ActiveModel {
        key: Set(key.into()),
        value: Set(value.into()),
        updated_at: Set(Utc::now().timestamp_millis()),
    })
    .on_conflict(
        OnConflict::column(system_state::Column::Key)
            .update_column(system_state::Column::UpdatedAt)
            .to_owned(),
    )
    .exec(db)
    .await
    .map_err(map_db)?;
    Ok(())
}

#[derive(Clone)]
pub struct SeaOrmMetadataStore {
    write_db: DatabaseConnection,
    read_db: DatabaseConnection,
    anonymous_dashboard: bool,
}

impl SeaOrmMetadataStore {
    /// Wraps existing SQLite WAL write/read pools with zero extra connections.
    pub fn from_sqlite_pools(write_pool: sqlx::SqlitePool, read_pool: sqlx::SqlitePool) -> Self {
        Self {
            write_db: SqlxSqliteConnector::from_sqlx_sqlite_pool(write_pool),
            anonymous_dashboard: false,
            read_db: SqlxSqliteConnector::from_sqlx_sqlite_pool(read_pool),
        }
    }

    /// Wraps an existing PostgreSQL `sqlx::PgPool` with zero extra connections.
    pub fn from_pg_pool(pool: sqlx::PgPool) -> Self {
        let conn = SqlxPostgresConnector::from_sqlx_postgres_pool(pool);
        Self {
            write_db: conn.clone(),
            read_db: conn,
            anonymous_dashboard: false,
        }
    }

    pub fn with_anonymous_dashboard(mut self, enabled: bool) -> Self {
        self.anonymous_dashboard = enabled;
        self
    }

    async fn ensure_default_clients(
        &self,
        tx: &sea_orm::DatabaseTransaction,
        project_id: Uuid,
        now: i64,
        existing: Option<ClientRecord>,
    ) -> TrackdockResult<ClientRecord> {
        let insert = async |name: &str, mode: ClientMode| {
            clients::ActiveModel {
                id: Set(Uuid::now_v7()),
                project_id: Set(project_id),
                name: Set(name.to_string()),
                client_id: Set(new_client_id(mode)),
                secret_hash: Set(String::new()),
                mode: Set(mode_to_str(mode).to_string()),
                cors_origins: Set(json!([])),
                disabled: Set(false),
                expires_at: Set(None),
                revoked_at: Set(None),
                created_at: Set(now),
            }
            .insert(tx)
            .await
            .map(to_client_record)
            .map_err(map_db)
        };
        let client = match existing {
            Some(client) => client,
            None => insert("Default Write Client", ClientMode::Write).await?,
        };
        // Switching to local mode must never grant management rights to an existing SDK ID.
        if self.anonymous_dashboard
            && client.mode != ClientMode::Root
            && users::Entity::find().count(tx).await.map_err(map_db)? == 0
        {
            return insert("Local Dashboard", ClientMode::Root).await;
        }
        Ok(client)
    }

    async fn allocate_org_slug(&self, name: &str) -> TrackdockResult<String> {
        let base = slugify(name, "org");
        let mut candidate = base.clone();
        for _ in 0..8 {
            let exists = organizations::Entity::find()
                .filter(organizations::Column::Slug.eq(&candidate))
                .count(&self.write_db)
                .await
                .map_err(map_db)?;
            if exists == 0 {
                return Ok(candidate);
            }
            candidate = with_random_suffix(&base);
        }
        Ok(with_random_suffix(&base))
    }

    async fn allocate_project_slug(&self, org_id: Uuid, name: &str) -> TrackdockResult<String> {
        let base = slugify(name, "proj");
        let mut candidate = base.clone();
        for _ in 0..8 {
            let exists = projects::Entity::find()
                .filter(projects::Column::OrgId.eq(org_id))
                .filter(projects::Column::Slug.eq(&candidate))
                .count(&self.write_db)
                .await
                .map_err(map_db)?;
            if exists == 0 {
                return Ok(candidate);
            }
            candidate = with_random_suffix(&base);
        }
        Ok(with_random_suffix(&base))
    }
}

fn map_db(err: DbErr) -> TrackdockError {
    TrackdockError::Storage(err.to_string())
}

fn mode_to_str(mode: ClientMode) -> &'static str {
    match mode {
        ClientMode::Read => "read",
        ClientMode::Write => "write",
        ClientMode::Root => "root",
    }
}

fn parse_mode(raw: &str) -> ClientMode {
    match raw {
        "read" => ClientMode::Read,
        "root" => ClientMode::Root,
        _ => ClientMode::Write,
    }
}

fn parse_org_role(raw: &str) -> TrackdockResult<OrgRole> {
    OrgRole::parse(raw)
        .ok_or_else(|| TrackdockError::Storage(format!("invalid org role stored: {raw}")))
}

fn json_to_string_vec(val: &Value) -> Vec<String> {
    serde_json::from_value(val.clone()).unwrap_or_default()
}

fn to_org_record(m: organizations::Model) -> OrganizationRecord {
    OrganizationRecord {
        id: m.id,
        name: m.name,
        slug: m.slug,
        plan: m.plan,
        status: m.status,
        monthly_event_limit: m.monthly_event_limit,
        retention_days: m.retention_days,
        created_at_ms: m.created_at,
        updated_at_ms: m.updated_at,
    }
}

fn to_project_record(m: projects::Model) -> ProjectRecord {
    ProjectRecord {
        id: m.id,
        org_id: m.org_id,
        slug: m.slug,
        name: m.name,
        project_type: ProjectType::parse(&m.project_type),
        timezone: m.timezone,
        domain: m.domain,
        cors_origins: json_to_string_vec(&m.cors_origins),
        security: m.settings.get("security").cloned(),
        retention_days: m.retention_days.max(7) as u32,
    }
}

fn new_client_id(mode: ClientMode) -> String {
    let prefix = match mode {
        ClientMode::Read => "td_read_",
        ClientMode::Write => "td_pub_",
        ClientMode::Root => "td_root_",
    };
    format!("{prefix}{}", &Uuid::new_v4().simple().to_string()[..16])
}

fn credentials(mode: ClientMode) -> (String, String) {
    (
        new_client_id(mode),
        format!("td_sec_{}", Uuid::new_v4().simple()),
    )
}

impl SeaOrmMetadataStore {
    async fn client_for_edit(&self, project: Uuid, id: Uuid) -> TrackdockResult<clients::Model> {
        clients::Entity::find_by_id(id)
            .filter(clients::Column::ProjectId.eq(project))
            .filter(clients::Column::RevokedAt.is_null())
            .one(&self.write_db)
            .await
            .map_err(map_db)?
            .ok_or_else(|| TrackdockError::NotFound("client not found".into()))
    }
}

fn to_client_record(m: clients::Model) -> ClientRecord {
    ClientRecord {
        id: m.id,
        project_id: m.project_id,
        name: m.name,
        client_id: m.client_id,
        secret_hash: m.secret_hash,
        mode: parse_mode(&m.mode),
        disabled: m.disabled,
        expires_at: m.expires_at,
        cors_origins: json_to_string_vec(&m.cors_origins),
    }
}

fn to_dashboard_record(m: dashboards::Model) -> DashboardRecord {
    DashboardRecord {
        id: m.id,
        project_id: m.project_id,
        name: m.name,
        description: m.description,
        is_default: m.is_default,
        created_at_ms: m.created_at,
        updated_at_ms: m.updated_at,
    }
}

fn to_chart_record(m: chart_reports::Model) -> ChartReportRecord {
    ChartReportRecord {
        id: m.id,
        dashboard_id: m.dashboard_id,
        project_id: m.project_id,
        name: m.name,
        chart_type: m.chart_type,
        query_spec: m.query_spec,
        created_at_ms: m.created_at,
        updated_at_ms: m.updated_at,
    }
}

fn to_alert_record(m: alert_rules::Model) -> AlertRuleRecord {
    AlertRuleRecord {
        id: m.id,
        project_id: m.project_id,
        name: m.name,
        enabled: m.enabled,
        kind: m.kind,
        condition_spec: m.condition_spec,
        channels_spec: m.channels_spec,
        cooldown_seconds: m.cooldown_seconds.max(0) as u32,
        last_triggered_at_ms: m.last_triggered_at,
        created_at_ms: m.created_at,
        updated_at_ms: m.updated_at,
    }
}

fn to_delivery_record(m: alert_deliveries::Model) -> AlertDeliveryRecord {
    AlertDeliveryRecord {
        id: m.id,
        alert_id: m.alert_id,
        project_id: m.project_id,
        event_name: m.event_name,
        status: m.status,
        message: m.message,
        created_at_ms: m.created_at,
    }
}

fn to_share_tuple(m: share_links::Model) -> (ShareLinkRecord, Option<String>) {
    let has_password = m
        .password_hash
        .as_deref()
        .map(|s| !s.is_empty())
        .unwrap_or(false);
    let rec = ShareLinkRecord {
        id: m.id,
        project_id: m.project_id,
        dashboard_id: m.dashboard_id,
        token: m.token,
        has_password,
        expires_at_ms: m.expires_at,
        created_at_ms: m.created_at,
    };
    (rec, m.password_hash)
}

fn to_widget_record(m: project_widgets::Model) -> ProjectWidgetRecord {
    let widget_type = WidgetType::from_str_opt(&m.widget_type).unwrap_or(WidgetType::Realtime);
    let options: WidgetOptions = serde_json::from_value(m.options_json).unwrap_or_default();
    ProjectWidgetRecord {
        id: m.id,
        project_id: m.project_id,
        widget_type,
        token: m.token,
        enabled: m.enabled,
        options,
        created_at_ms: m.created_at,
        updated_at_ms: m.updated_at,
    }
}

fn to_payment_webhook_record(m: project_payment_webhooks::Model) -> ProjectPaymentWebhookRecord {
    let provider =
        PaymentWebhookProvider::from_str_opt(&m.provider).unwrap_or(PaymentWebhookProvider::Stripe);
    ProjectPaymentWebhookRecord {
        id: m.id,
        project_id: m.project_id,
        provider,
        signing_secret: m.signing_secret,
        secret_hint: m.secret_hint,
        created_at_ms: m.created_at,
        updated_at_ms: m.updated_at,
    }
}

fn to_gsc_connection_record(m: project_gsc_connections::Model) -> ProjectGscConnectionRecord {
    ProjectGscConnectionRecord {
        id: m.id,
        project_id: m.project_id,
        google_email: m.google_email,
        site_url: m.site_url,
        brand_terms: m.brand_terms,
        encrypted_refresh_token: m.encrypted_refresh_token,
        encrypted_access_token: m.encrypted_access_token,
        token_expires_at_ms: m.token_expires_at,
        created_at_ms: m.created_at,
        updated_at_ms: m.updated_at,
    }
}

#[async_trait]
impl MetadataStore for SeaOrmMetadataStore {
    async fn claim_event_id(
        &self,
        project_id: Uuid,
        receipt_id: Uuid,
        created_at_ms: i64,
    ) -> TrackdockResult<Option<EventClaim>> {
        use event_receipts::Column::{EventId, LeaseUntil, ProjectId};
        use sea_orm::sea_query::Expr;

        let now = Utc::now().timestamp_millis();
        let lease_until = now + 30_000;
        let claimed = event_receipts::Entity::insert(event_receipts::ActiveModel {
            project_id: Set(project_id),
            event_id: Set(receipt_id),
            received_at: Set(now),
            created_at: Set(created_at_ms),
            lease_until: Set(lease_until),
        })
        .on_conflict(
            OnConflict::columns([ProjectId, EventId])
                .update_column(LeaseUntil)
                // Keep both original timestamps so storage retries use the same primary key.
                .action_and_where(
                    Expr::col((event_receipts::Entity, LeaseUntil))
                        .gt(0)
                        .and(Expr::col((event_receipts::Entity, LeaseUntil)).lte(now)),
                )
                .to_owned(),
        )
        .exec_with_returning(&self.write_db)
        .await;
        match claimed {
            Ok(row) => Ok(Some(EventClaim {
                created_at_ms: row.created_at,
                received_at_ms: row.received_at,
                lease_until_ms: row.lease_until,
            })),
            // PostgreSQL RETURNING and the SQLite fallback use different errors for a no-op.
            Err(DbErr::RecordNotInserted | DbErr::RecordNotFound(_)) => {
                let receipt = event_receipts::Entity::find_by_id((project_id, receipt_id))
                    .one(&self.write_db)
                    .await
                    .map_err(map_db)?;
                match receipt {
                    Some(row) if row.lease_until == 0 => Ok(None),
                    _ => Err(TrackdockError::Unavailable("eventId is being queued; retry the request".into())),
                }
            }
            Err(err) => Err(map_db(err)),
        }
    }

    async fn finish_event_claim(
        &self,
        project_id: Uuid,
        receipt_id: Uuid,
        claim: EventClaim,
        accepted: bool,
    ) -> TrackdockResult<()> {
        use event_receipts::Column::{EventId, LeaseUntil, ProjectId};
        // Zero marks a queued event. An expired lease makes a failed enqueue immediately retryable.
        event_receipts::Entity::update_many()
            .col_expr(LeaseUntil, sea_orm::sea_query::Expr::value(if accepted { 0_i64 } else { 1_i64 }))
            .filter(ProjectId.eq(project_id))
            .filter(EventId.eq(receipt_id))
            .filter(LeaseUntil.eq(claim.lease_until_ms))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(())
    }

    async fn prune_event_receipts(&self, now_ms: i64) -> TrackdockResult<()> {
        const RETENTION_MS: i64 = 7 * 86_400_000;
        event_receipts::Entity::delete_many()
            .filter(event_receipts::Column::ReceivedAt.lte(now_ms - RETENTION_MS))
            .filter(event_receipts::Column::LeaseUntil.lte(now_ms))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(())
    }

    async fn resolve_client(&self, client_id: &str) -> TrackdockResult<Option<ClientRecord>> {
        let row = clients::Entity::find()
            .filter(clients::Column::ClientId.eq(client_id))
            .filter(clients::Column::RevokedAt.is_null())
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_client_record).filter(ClientRecord::is_active))
    }

    async fn get_project(&self, project_id: Uuid) -> TrackdockResult<Option<ProjectRecord>> {
        let row = projects::Entity::find_by_id(project_id)
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_project_record))
    }

    async fn list_projects(&self) -> TrackdockResult<Vec<ProjectRecord>> {
        let rows = projects::Entity::find()
            .order_by_asc(projects::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_project_record).collect())
    }

    async fn list_projects_for_org(&self, org_id: Uuid) -> TrackdockResult<Vec<ProjectRecord>> {
        let rows = projects::Entity::find()
            .filter(projects::Column::OrgId.eq(org_id))
            .order_by_asc(projects::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_project_record).collect())
    }

    async fn list_projects_for_user(&self, user_id: Uuid) -> TrackdockResult<Vec<ProjectRecord>> {
        let memberships = org_members::Entity::find()
            .filter(org_members::Column::UserId.eq(user_id))
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        let org_ids: Vec<Uuid> = memberships.into_iter().map(|m| m.org_id).collect();
        if org_ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = projects::Entity::find()
            .filter(projects::Column::OrgId.is_in(org_ids))
            .order_by_asc(projects::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_project_record).collect())
    }

    async fn create_project(
        &self,
        settings: ProjectSettings<'_>,
    ) -> TrackdockResult<(ProjectRecord, CreatedClient)> {
        let _ = self.ensure_default_project().await?;
        let first_org = organizations::Entity::find()
            .order_by_asc(organizations::Column::CreatedAt)
            .one(&self.read_db)
            .await
            .map_err(map_db)?
            .ok_or_else(|| TrackdockError::Storage("default organization missing".into()))?;
        self.create_project_in_org(first_org.id, settings).await
    }

    async fn create_project_in_org(
        &self,
        org_id: Uuid,
        settings: ProjectSettings<'_>,
    ) -> TrackdockResult<(ProjectRecord, CreatedClient)> {
        let ProjectSettings {
            name,
            project_type,
            timezone,
            domain,
            cors_origins,
            retention_days,
        } = settings;
        let now = Utc::now().timestamp_millis();
        let project_id = Uuid::now_v7();
        let slug = self.allocate_project_slug(org_id, name).await?;
        let cors_vec: Vec<String> = if cors_origins.is_empty() {
            vec!["*".into()]
        } else {
            cors_origins.to_vec()
        };
        let cors_val = serde_json::to_value(&cors_vec).unwrap_or_else(|_| json!(["*"]));
        let retention = retention_days.clamp(7, 3650);

        let tx = self.write_db.begin().await.map_err(map_db)?;
        projects::ActiveModel {
            id: Set(project_id),
            org_id: Set(org_id),
            slug: Set(slug.clone()),
            name: Set(name.to_string()),
            project_type: Set(project_type.as_str().to_string()),
            timezone: Set(timezone.unwrap_or("UTC").to_string()),
            domain: Set(domain.to_string()),
            cors_origins: Set(cors_val.clone()),
            retention_days: Set(retention as i32),
            settings: Set(json!({})),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&tx)
        .await
        .map_err(map_db)?;

        let client = self.ensure_default_clients(&tx, project_id, now, None).await?;
        tx.commit().await.map_err(map_db)?;

        let project = ProjectRecord {
            id: project_id,
            org_id,
            slug,
            name: name.to_string(),
            project_type,
            timezone: timezone.unwrap_or("UTC").to_string(),
            domain: domain.to_string(),
            cors_origins: cors_vec.clone(),
            security: None,
            retention_days: retention,
        };
        let created_client = CreatedClient {
            client,
            client_secret: String::new(),
        };
        Ok((project, created_client))
    }

    async fn update_project(
        &self,
        project_id: Uuid,
        settings: ProjectSettings<'_>,
    ) -> TrackdockResult<Option<ProjectRecord>> {
        let ProjectSettings {
            name,
            project_type,
            timezone,
            domain,
            cors_origins,
            retention_days,
        } = settings;
        let Some(existing) = projects::Entity::find_by_id(project_id)
            .one(&self.write_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let now = Utc::now().timestamp_millis();
        let cors_vec: Vec<String> = if cors_origins.is_empty() {
            vec!["*".into()]
        } else {
            cors_origins.to_vec()
        };
        let cors_val = serde_json::to_value(&cors_vec).unwrap_or_else(|_| json!(["*"]));

        let mut active: projects::ActiveModel = existing.into();
        active.name = Set(name.to_string());
        active.project_type = Set(project_type.as_str().to_string());
        if let Some(timezone) = timezone {
            active.timezone = Set(timezone.to_string());
        }
        active.domain = Set(domain.to_string());
        active.cors_origins = Set(cors_val);
        active.retention_days = Set(retention_days.clamp(7, 3650) as i32);
        active.updated_at = Set(now);
        let updated = active.update(&self.write_db).await.map_err(map_db)?;
        Ok(Some(to_project_record(updated)))
    }

    async fn transfer_project(
        &self,
        project_id: Uuid,
        target_org_id: Uuid,
    ) -> TrackdockResult<Option<ProjectRecord>> {
        let tx = self.write_db.begin().await.map_err(map_db)?;
        let Some(existing) = projects::Entity::find_by_id(project_id)
            .one(&tx)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        if existing.org_id == target_org_id {
            return Err(TrackdockError::InvalidInput(
                "project is already in the target organization".into(),
            ));
        }
        let target_exists = organizations::Entity::find_by_id(target_org_id)
            .count(&tx)
            .await
            .map_err(map_db)?;
        if target_exists == 0 {
            return Err(TrackdockError::NotFound(
                "target organization not found".into(),
            ));
        }

        // Preserve the existing slug when unused in the target org; otherwise append a random
        // suffix so the `(org_id, slug)` uniqueness constraint never fails on cross-org transfer.
        let base = slugify(&existing.slug, "proj");
        let mut new_slug = base.clone();
        for _ in 0..8 {
            let clash = projects::Entity::find()
                .filter(projects::Column::OrgId.eq(target_org_id))
                .filter(projects::Column::Slug.eq(&new_slug))
                .count(&tx)
                .await
                .map_err(map_db)?;
            if clash == 0 {
                break;
            }
            new_slug = with_random_suffix(&base);
        }

        let mut active: projects::ActiveModel = existing.into();
        active.org_id = Set(target_org_id);
        active.slug = Set(new_slug);
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&tx).await.map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;
        Ok(Some(to_project_record(updated)))
    }

    async fn delete_project(&self, project_id: Uuid) -> TrackdockResult<bool> {
        let res = projects::Entity::delete_by_id(project_id)
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn list_clients(&self, project_id: Uuid) -> TrackdockResult<Vec<ClientRecord>> {
        let rows = clients::Entity::find()
            .filter(clients::Column::ProjectId.eq(project_id))
            .filter(clients::Column::RevokedAt.is_null())
            .order_by_asc(clients::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_client_record).collect())
    }

    async fn set_security(&self, project: Uuid, policy: Value) -> TrackdockResult<()> {
        let mut row = projects::Entity::find_by_id(project)
            .one(&self.write_db)
            .await
            .map_err(map_db)?
            .ok_or_else(|| TrackdockError::NotFound("project not found".into()))?;
        let mut settings = std::mem::take(&mut row.settings);
        settings["security"] = policy;
        let mut active: projects::ActiveModel = row.into();
        active.settings = Set(settings);
        active.updated_at = Set(Utc::now().timestamp_millis());
        active.update(&self.write_db).await.map_err(map_db)?;
        Ok(())
    }

    async fn update_client(
        &self,
        project: Uuid,
        id: Uuid,
        policy: trackdock_core::ClientPolicy,
    ) -> TrackdockResult<ClientRecord> {
        let mut active: clients::ActiveModel = self.client_for_edit(project, id).await?.into();
        active.cors_origins = Set(json!(policy.cors_origins));
        active.disabled = Set(policy.disabled);
        active.expires_at = Set(policy.expires_at);
        Ok(to_client_record(
            active.update(&self.write_db).await.map_err(map_db)?,
        ))
    }

    async fn rotate_client(&self, project: Uuid, id: Uuid) -> TrackdockResult<CreatedClient> {
        let row = self.client_for_edit(project, id).await?;
        // Browser writes authenticate by public ID alone. Replace both credentials atomically.
        let (public, client_secret) = credentials(parse_mode(&row.mode));
        let mut active: clients::ActiveModel = row.into();
        active.client_id = Set(public);
        active.secret_hash = Set(hash_secret(&client_secret));
        let client = to_client_record(active.update(&self.write_db).await.map_err(map_db)?);
        Ok(CreatedClient {
            client,
            client_secret,
        })
    }

    async fn create_client(
        &self,
        project_id: Uuid,
        name: &str,
        mode: ClientMode,
        cors_origins: &[String],
    ) -> TrackdockResult<CreatedClient> {
        let id = Uuid::now_v7();
        let now = Utc::now().timestamp_millis();
        let (public_client_id, plain_secret) = credentials(mode);
        let secret_hash = hash_secret(&plain_secret);
        let cors_vec = cors_origins.to_vec();
        let cors_val = json!(cors_vec);

        clients::ActiveModel {
            id: Set(id),
            project_id: Set(project_id),
            name: Set(name.to_string()),
            client_id: Set(public_client_id.clone()),
            secret_hash: Set(secret_hash.clone()),
            mode: Set(mode_to_str(mode).to_string()),
            cors_origins: Set(cors_val),
            disabled: Set(false),
            expires_at: Set(None),
            revoked_at: Set(None),
            created_at: Set(now),
        }
        .insert(&self.write_db)
        .await
        .map_err(map_db)?;

        Ok(CreatedClient {
            client: ClientRecord {
                id,
                project_id,
                name: name.to_string(),
                client_id: public_client_id,
                secret_hash,
                mode,
                disabled: false,
                expires_at: None,
                cors_origins: cors_vec,
            },
            client_secret: plain_secret,
        })
    }

    async fn revoke_client(
        &self,
        project_id: Uuid,
        client_record_id: Uuid,
    ) -> TrackdockResult<bool> {
        let now = Utc::now().timestamp_millis();
        let res = clients::Entity::update_many()
            .col_expr(clients::Column::RevokedAt, sea_orm::sea_query::Expr::value(now))
            .filter(clients::Column::Id.eq(client_record_id))
            .filter(clients::Column::ProjectId.eq(project_id))
            .filter(clients::Column::RevokedAt.is_null())
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn upsert_analytics_group(
        &self,
        project: Uuid,
        id: &str,
        data: Value,
    ) -> TrackdockResult<()> {
        use analytics_groups::Column::{Data, GroupId, ProjectId};
        analytics_groups::Entity::insert(analytics_groups::ActiveModel {
            project_id: Set(project),
            group_id: Set(id.to_owned()),
            data: Set(data),
        })
        .on_conflict(
            OnConflict::columns([ProjectId, GroupId])
                .update_column(Data)
                .to_owned(),
        )
        .exec_without_returning(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(())
    }

    async fn analytics_group(&self, project: Uuid, id: &str) -> TrackdockResult<Option<Value>> {
        Ok(
            analytics_groups::Entity::find_by_id((project, id.to_owned()))
                .one(&self.read_db)
                .await
                .map_err(map_db)?
                .map(|row| row.data),
        )
    }

    async fn get_system_state(&self, key: &str) -> TrackdockResult<Option<String>> {
        let row = system_state::Entity::find_by_id(key.to_string())
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(|m| m.value))
    }

    async fn set_system_state(&self, key: &str, value: &str) -> TrackdockResult<()> {
        if key == "auth_signing_secret" {
            return initialize_state(&self.write_db, key, value).await;
        }
        let now = Utc::now().timestamp_millis();
        system_state::Entity::insert(system_state::ActiveModel {
            key: Set(key.to_string()),
            value: Set(value.to_string()),
            updated_at: Set(now),
        })
        .on_conflict(
            OnConflict::column(system_state::Column::Key)
                .update_columns([system_state::Column::Value, system_state::Column::UpdatedAt])
                .to_owned(),
        )
        .exec(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(())
    }

    async fn ensure_default_project(&self) -> TrackdockResult<ClientRecord> {
        let pick_best_client = |rows: Vec<clients::Model>| -> Option<ClientRecord> {
            let mut parsed: Vec<ClientRecord> = rows
                .into_iter()
                .map(to_client_record)
                .filter(ClientRecord::is_active)
                .collect();
            parsed.sort_by_key(|c| match c.mode {
                ClientMode::Root => 0,
                ClientMode::Read => 1,
                ClientMode::Write => 2,
            });
            parsed.into_iter().next()
        };

        let existing = clients::Entity::find()
            .filter(clients::Column::RevokedAt.is_null())
            .order_by_asc(clients::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        if let Some(best) = pick_best_client(existing) {
            if !self.anonymous_dashboard
                || best.mode == ClientMode::Root
                || self.count_users().await? > 0
            {
                return Ok(best);
            }
        }

        // Re-check inside a write transaction so concurrent first-boot calls to `/v1/bootstrap`
        // and `/v1/auth/status` never race on the `"default"` org/project UNIQUE constraint.
        let tx = self.write_db.begin().await.map_err(map_db)?;
        if self.anonymous_dashboard {
            // Serialize local provisioning with other bootstraps and the first signup.
            initialize_state(&tx, "registration_lock", "").await?;
        }
        let existing_in_tx = clients::Entity::find()
            .filter(clients::Column::RevokedAt.is_null())
            .order_by_asc(clients::Column::CreatedAt)
            .all(&tx)
            .await
            .map_err(map_db)?;
        let now = Utc::now().timestamp_millis();
        if let Some(best) = pick_best_client(existing_in_tx) {
            let client = self
                .ensure_default_clients(&tx, best.project_id, now, Some(best))
                .await?;
            tx.commit().await.map_err(map_db)?;
            return Ok(client);
        }

        let org = match organizations::Entity::find()
            .order_by_asc(organizations::Column::CreatedAt)
            .one(&tx)
            .await
            .map_err(map_db)?
        {
            Some(found) => found,
            None => {
                let org_id = Uuid::now_v7();
                let _ = organizations::Entity::insert(organizations::ActiveModel {
                    id: Set(org_id),
                    name: Set("Default Org".to_string()),
                    slug: Set("default".to_string()),
                    plan: Set("self_hosted".to_string()),
                    status: Set("active".to_string()),
                    monthly_event_limit: Set(None),
                    retention_days: Set(None),
                    created_at: Set(now),
                    updated_at: Set(now),
                })
                .on_conflict(
                    OnConflict::column(organizations::Column::Slug)
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&tx)
                .await;
                organizations::Entity::find()
                    .order_by_asc(organizations::Column::CreatedAt)
                    .one(&tx)
                    .await
                    .map_err(map_db)?
                    .ok_or_else(|| TrackdockError::Internal("failed to resolve default org".into()))?
            }
        };

        // Reuse an existing project if one already exists (e.g. when all clients were revoked)
        // instead of creating a duplicate `"Default Project"`.
        let project = match projects::Entity::find()
            .filter(projects::Column::OrgId.eq(org.id))
            .order_by_asc(projects::Column::CreatedAt)
            .one(&tx)
            .await
            .map_err(map_db)?
        {
            Some(found) => found,
            None => {
                let project_id = Uuid::now_v7();
                let _ = projects::Entity::insert(projects::ActiveModel {
                    id: Set(project_id),
                    org_id: Set(org.id),
                    slug: Set("default".to_string()),
                    name: Set("Default Project".to_string()),
                    project_type: Set(ProjectType::Web.as_str().to_string()),
                    timezone: Set(trackdock_core::default_utc()),
                    domain: Set("app.example.test".to_string()),
                    cors_origins: Set(json!(["*"])),
                    retention_days: Set(365),
                    settings: Set(json!({})),
                    created_at: Set(now),
                    updated_at: Set(now),
                })
                .on_conflict(
                    OnConflict::columns([projects::Column::OrgId, projects::Column::Slug])
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&tx)
                .await;
                projects::Entity::find()
                    .filter(projects::Column::OrgId.eq(org.id))
                    .order_by_asc(projects::Column::CreatedAt)
                    .one(&tx)
                    .await
                    .map_err(map_db)?
                    .ok_or_else(|| {
                        TrackdockError::Internal("failed to resolve default project".into())
                    })?
            }
        };

        // Re-check clients for the resolved project before inserting a new default client.
        let proj_clients = clients::Entity::find()
            .filter(clients::Column::ProjectId.eq(project.id))
            .filter(clients::Column::RevokedAt.is_null())
            .order_by_asc(clients::Column::CreatedAt)
            .all(&tx)
            .await
            .map_err(map_db)?;
        let client = self
            .ensure_default_clients(&tx, project.id, now, pick_best_client(proj_clients))
            .await?;
        tx.commit().await.map_err(map_db)?;
        Ok(client)
    }

    async fn list_dashboards(&self, project_id: Uuid) -> TrackdockResult<Vec<DashboardRecord>> {
        let rows = dashboards::Entity::find()
            .filter(dashboards::Column::ProjectId.eq(project_id))
            .order_by_desc(dashboards::Column::IsDefault)
            .order_by_asc(dashboards::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_dashboard_record).collect())
    }

    async fn create_dashboard(
        &self,
        project_id: Uuid,
        name: &str,
        description: &str,
    ) -> TrackdockResult<DashboardRecord> {
        let id = Uuid::now_v7();
        let now = Utc::now().timestamp_millis();
        let inserted = dashboards::ActiveModel {
            id: Set(id),
            project_id: Set(project_id),
            name: Set(name.to_string()),
            description: Set(description.to_string()),
            layout: Set(json!([])),
            is_default: Set(false),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(to_dashboard_record(inserted))
    }

    async fn update_dashboard(
        &self,
        project_id: Uuid,
        dashboard_id: Uuid,
        name: &str,
        description: &str,
    ) -> TrackdockResult<Option<DashboardRecord>> {
        let Some(existing) = dashboards::Entity::find_by_id(dashboard_id)
            .filter(dashboards::Column::ProjectId.eq(project_id))
            .one(&self.write_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let mut active: dashboards::ActiveModel = existing.into();
        active.name = Set(name.to_string());
        active.description = Set(description.to_string());
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&self.write_db).await.map_err(map_db)?;
        Ok(Some(to_dashboard_record(updated)))
    }

    async fn delete_dashboard(
        &self,
        project_id: Uuid,
        dashboard_id: Uuid,
    ) -> TrackdockResult<bool> {
        let res = dashboards::Entity::delete_many()
            .filter(dashboards::Column::Id.eq(dashboard_id))
            .filter(dashboards::Column::ProjectId.eq(project_id))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn list_charts(&self, dashboard_id: Uuid) -> TrackdockResult<Vec<ChartReportRecord>> {
        let rows = chart_reports::Entity::find()
            .filter(chart_reports::Column::DashboardId.eq(dashboard_id))
            .order_by_asc(chart_reports::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_chart_record).collect())
    }

    async fn create_chart(
        &self,
        dashboard_id: Uuid,
        project_id: Uuid,
        name: &str,
        chart_type: &str,
        query_spec: &Value,
    ) -> TrackdockResult<ChartReportRecord> {
        let id = Uuid::now_v7();
        let now = Utc::now().timestamp_millis();
        let inserted = chart_reports::ActiveModel {
            id: Set(id),
            dashboard_id: Set(dashboard_id),
            project_id: Set(project_id),
            name: Set(name.to_string()),
            chart_type: Set(chart_type.to_string()),
            query_spec: Set(query_spec.clone()),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(to_chart_record(inserted))
    }

    async fn update_chart(
        &self,
        project_id: Uuid,
        chart_id: Uuid,
        name: &str,
        chart_type: &str,
        query_spec: &Value,
    ) -> TrackdockResult<Option<ChartReportRecord>> {
        let Some(existing) = chart_reports::Entity::find_by_id(chart_id)
            .filter(chart_reports::Column::ProjectId.eq(project_id))
            .one(&self.write_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let mut active: chart_reports::ActiveModel = existing.into();
        active.name = Set(name.to_string());
        active.chart_type = Set(chart_type.to_string());
        active.query_spec = Set(query_spec.clone());
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&self.write_db).await.map_err(map_db)?;
        Ok(Some(to_chart_record(updated)))
    }

    async fn delete_chart(&self, project_id: Uuid, chart_id: Uuid) -> TrackdockResult<bool> {
        let res = chart_reports::Entity::delete_many()
            .filter(chart_reports::Column::Id.eq(chart_id))
            .filter(chart_reports::Column::ProjectId.eq(project_id))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn list_alerts(&self, project_id: Uuid) -> TrackdockResult<Vec<AlertRuleRecord>> {
        let rows = alert_rules::Entity::find()
            .filter(alert_rules::Column::ProjectId.eq(project_id))
            .order_by_desc(alert_rules::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_alert_record).collect())
    }

    async fn list_all_enabled_alerts(&self) -> TrackdockResult<Vec<AlertRuleRecord>> {
        let rows = alert_rules::Entity::find()
            .filter(alert_rules::Column::Enabled.eq(true))
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_alert_record).collect())
    }

    async fn create_alert(
        &self,
        project_id: Uuid,
        name: &str,
        kind: &str,
        condition_spec: &Value,
        channels_spec: &Value,
        cooldown_seconds: u32,
    ) -> TrackdockResult<AlertRuleRecord> {
        let id = Uuid::now_v7();
        let now = Utc::now().timestamp_millis();
        let inserted = alert_rules::ActiveModel {
            id: Set(id),
            project_id: Set(project_id),
            name: Set(name.to_string()),
            enabled: Set(true),
            kind: Set(kind.to_string()),
            condition_spec: Set(condition_spec.clone()),
            channels_spec: Set(channels_spec.clone()),
            cooldown_seconds: Set(cooldown_seconds as i32),
            last_triggered_at: Set(None),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(to_alert_record(inserted))
    }

    async fn update_alert(
        &self,
        project_id: Uuid,
        alert_id: Uuid,
        enabled: Option<bool>,
        name: Option<&str>,
        condition_spec: Option<&Value>,
        channels_spec: Option<&Value>,
        cooldown_seconds: Option<u32>,
    ) -> TrackdockResult<Option<AlertRuleRecord>> {
        let Some(existing) = alert_rules::Entity::find_by_id(alert_id)
            .filter(alert_rules::Column::ProjectId.eq(project_id))
            .one(&self.write_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let mut active: alert_rules::ActiveModel = existing.into();
        if let Some(v) = enabled {
            active.enabled = Set(v);
        }
        if let Some(v) = name {
            active.name = Set(v.to_string());
        }
        if let Some(v) = condition_spec {
            active.condition_spec = Set(v.clone());
        }
        if let Some(v) = channels_spec {
            active.channels_spec = Set(v.clone());
        }
        if let Some(v) = cooldown_seconds {
            active.cooldown_seconds = Set(v as i32);
        }
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&self.write_db).await.map_err(map_db)?;
        Ok(Some(to_alert_record(updated)))
    }

    async fn delete_alert(&self, project_id: Uuid, alert_id: Uuid) -> TrackdockResult<bool> {
        let res = alert_rules::Entity::delete_many()
            .filter(alert_rules::Column::Id.eq(alert_id))
            .filter(alert_rules::Column::ProjectId.eq(project_id))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn record_alert_delivery(
        &self,
        alert_id: Uuid,
        project_id: Uuid,
        event_name: &str,
        status: &str,
        message: &str,
    ) -> TrackdockResult<AlertDeliveryRecord> {
        let id = Uuid::now_v7();
        let now = Utc::now().timestamp_millis();
        let tx = self.write_db.begin().await.map_err(map_db)?;
        let inserted = alert_deliveries::ActiveModel {
            id: Set(id),
            alert_id: Set(alert_id),
            project_id: Set(project_id),
            event_name: Set(event_name.to_string()),
            status: Set(status.to_string()),
            message: Set(message.to_string()),
            created_at: Set(now),
        }
        .insert(&tx)
        .await
        .map_err(map_db)?;

        alert_rules::Entity::update_many()
            .col_expr(
                alert_rules::Column::LastTriggeredAt,
                sea_orm::sea_query::Expr::value(now),
            )
            .filter(alert_rules::Column::Id.eq(alert_id))
            .exec(&tx)
            .await
            .map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;
        Ok(to_delivery_record(inserted))
    }

    async fn list_alert_deliveries(
        &self,
        project_id: Uuid,
        limit: u32,
    ) -> TrackdockResult<Vec<AlertDeliveryRecord>> {
        let rows = alert_deliveries::Entity::find()
            .filter(alert_deliveries::Column::ProjectId.eq(project_id))
            .order_by_desc(alert_deliveries::Column::CreatedAt)
            .limit(limit.clamp(1, 200) as u64)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_delivery_record).collect())
    }

    async fn list_share_links(&self, project_id: Uuid) -> TrackdockResult<Vec<ShareLinkRecord>> {
        let rows = share_links::Entity::find()
            .filter(share_links::Column::ProjectId.eq(project_id))
            .order_by_desc(share_links::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(|m| to_share_tuple(m).0).collect())
    }

    async fn create_share_link(
        &self,
        project_id: Uuid,
        dashboard_id: Option<Uuid>,
        password_hash: Option<&str>,
        expires_at_ms: Option<i64>,
    ) -> TrackdockResult<ShareLinkRecord> {
        let id = Uuid::now_v7();
        let now = Utc::now().timestamp_millis();
        let token = format!("sh_{}", &Uuid::new_v4().simple().to_string()[..20]);
        let inserted = share_links::ActiveModel {
            id: Set(id),
            project_id: Set(project_id),
            dashboard_id: Set(dashboard_id),
            token: Set(token),
            password_hash: Set(password_hash.map(ToOwned::to_owned)),
            expires_at: Set(expires_at_ms),
            created_at: Set(now),
        }
        .insert(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(to_share_tuple(inserted).0)
    }

    async fn resolve_share_link(
        &self,
        token: &str,
    ) -> TrackdockResult<Option<(ShareLinkRecord, Option<String>)>> {
        let row = share_links::Entity::find()
            .filter(share_links::Column::Token.eq(token))
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_share_tuple))
    }

    async fn delete_share_link(&self, project_id: Uuid, share_id: Uuid) -> TrackdockResult<bool> {
        let res = share_links::Entity::delete_many()
            .filter(share_links::Column::Id.eq(share_id))
            .filter(share_links::Column::ProjectId.eq(project_id))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn list_project_widgets(
        &self,
        project_id: Uuid,
    ) -> TrackdockResult<Vec<ProjectWidgetRecord>> {
        let rows = project_widgets::Entity::find()
            .filter(project_widgets::Column::ProjectId.eq(project_id))
            .order_by_asc(project_widgets::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_widget_record).collect())
    }

    async fn upsert_project_widget(
        &self,
        project_id: Uuid,
        widget_type: WidgetType,
        enabled: bool,
        options: WidgetOptions,
    ) -> TrackdockResult<ProjectWidgetRecord> {
        let now = Utc::now().timestamp_millis();
        let type_str = widget_type.as_str().to_string();
        let options_json = serde_json::to_value(&options)
            .map_err(|e| TrackdockError::Internal(format!("serialize widget options: {e}")))?;

        let existing = project_widgets::Entity::find()
            .filter(project_widgets::Column::ProjectId.eq(project_id))
            .filter(project_widgets::Column::WidgetType.eq(type_str.as_str()))
            .one(&self.write_db)
            .await
            .map_err(map_db)?;

        if let Some(row) = existing {
            // Preserve the widget's token across enable/disable/option updates so existing
            // website embeds resume seamlessly if a user temporarily toggles a widget off.
            let mut active: project_widgets::ActiveModel = row.into();
            active.enabled = Set(enabled);
            active.options_json = Set(options_json);
            active.updated_at = Set(now);
            let updated = active.update(&self.write_db).await.map_err(map_db)?;
            return Ok(to_widget_record(updated));
        }

        let token = format!("wgt_{}", &Uuid::new_v4().simple().to_string()[..16]);
        let inserted = project_widgets::ActiveModel {
            id: Set(Uuid::now_v7()),
            project_id: Set(project_id),
            widget_type: Set(type_str),
            token: Set(token),
            enabled: Set(enabled),
            options_json: Set(options_json),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(to_widget_record(inserted))
    }

    async fn resolve_project_widget(
        &self,
        token: &str,
    ) -> TrackdockResult<Option<ProjectWidgetRecord>> {
        let row = project_widgets::Entity::find()
            .filter(project_widgets::Column::Token.eq(token))
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_widget_record))
    }

    async fn list_project_payment_webhooks(
        &self,
        project_id: Uuid,
    ) -> TrackdockResult<Vec<ProjectPaymentWebhookRecord>> {
        let rows = project_payment_webhooks::Entity::find()
            .filter(project_payment_webhooks::Column::ProjectId.eq(project_id))
            .order_by_asc(project_payment_webhooks::Column::Provider)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_payment_webhook_record).collect())
    }

    async fn get_project_payment_webhook(
        &self,
        project_id: Uuid,
        provider: PaymentWebhookProvider,
    ) -> TrackdockResult<Option<ProjectPaymentWebhookRecord>> {
        let row = project_payment_webhooks::Entity::find()
            .filter(project_payment_webhooks::Column::ProjectId.eq(project_id))
            .filter(project_payment_webhooks::Column::Provider.eq(provider.as_str()))
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_payment_webhook_record))
    }

    async fn upsert_project_payment_webhook(
        &self,
        project_id: Uuid,
        provider: PaymentWebhookProvider,
        signing_secret: &str,
        secret_hint: &str,
    ) -> TrackdockResult<ProjectPaymentWebhookRecord> {
        let now = Utc::now().timestamp_millis();
        let provider_str = provider.as_str().to_string();

        let existing = project_payment_webhooks::Entity::find()
            .filter(project_payment_webhooks::Column::ProjectId.eq(project_id))
            .filter(project_payment_webhooks::Column::Provider.eq(provider_str.as_str()))
            .one(&self.write_db)
            .await
            .map_err(map_db)?;

        if let Some(row) = existing {
            let mut active: project_payment_webhooks::ActiveModel = row.into();
            active.signing_secret = Set(signing_secret.to_string());
            active.secret_hint = Set(secret_hint.to_string());
            active.updated_at = Set(now);
            let updated = active.update(&self.write_db).await.map_err(map_db)?;
            return Ok(to_payment_webhook_record(updated));
        }

        let inserted = project_payment_webhooks::ActiveModel {
            id: Set(Uuid::now_v7()),
            project_id: Set(project_id),
            provider: Set(provider_str),
            signing_secret: Set(signing_secret.to_string()),
            secret_hint: Set(secret_hint.to_string()),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(to_payment_webhook_record(inserted))
    }

    async fn delete_project_payment_webhook(
        &self,
        project_id: Uuid,
        provider: PaymentWebhookProvider,
    ) -> TrackdockResult<bool> {
        let res = project_payment_webhooks::Entity::delete_many()
            .filter(project_payment_webhooks::Column::ProjectId.eq(project_id))
            .filter(project_payment_webhooks::Column::Provider.eq(provider.as_str()))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn get_project_gsc_connection(
        &self,
        project_id: Uuid,
    ) -> TrackdockResult<Option<ProjectGscConnectionRecord>> {
        let row = project_gsc_connections::Entity::find()
            .filter(project_gsc_connections::Column::ProjectId.eq(project_id))
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_gsc_connection_record))
    }

    async fn upsert_project_gsc_connection(
        &self,
        project_id: Uuid,
        google_email: &str,
        site_url: Option<&str>,
        brand_terms: &str,
        encrypted_refresh_token: &str,
        encrypted_access_token: Option<&str>,
        token_expires_at_ms: Option<i64>,
    ) -> TrackdockResult<ProjectGscConnectionRecord> {
        let now = Utc::now().timestamp_millis();
        let existing = project_gsc_connections::Entity::find()
            .filter(project_gsc_connections::Column::ProjectId.eq(project_id))
            .one(&self.write_db)
            .await
            .map_err(map_db)?;

        if let Some(row) = existing {
            let mut active: project_gsc_connections::ActiveModel = row.into();
            active.google_email = Set(google_email.to_string());
            if site_url.is_some() {
                active.site_url = Set(site_url.map(ToOwned::to_owned));
            }
            if !brand_terms.is_empty() {
                active.brand_terms = Set(brand_terms.to_string());
            }
            active.encrypted_refresh_token = Set(encrypted_refresh_token.to_string());
            active.encrypted_access_token = Set(encrypted_access_token.map(ToOwned::to_owned));
            active.token_expires_at = Set(token_expires_at_ms);
            active.updated_at = Set(now);
            let updated = active.update(&self.write_db).await.map_err(map_db)?;
            return Ok(to_gsc_connection_record(updated));
        }

        let inserted = project_gsc_connections::ActiveModel {
            id: Set(Uuid::now_v7()),
            project_id: Set(project_id),
            google_email: Set(google_email.to_string()),
            site_url: Set(site_url.map(ToOwned::to_owned)),
            brand_terms: Set(brand_terms.to_string()),
            encrypted_refresh_token: Set(encrypted_refresh_token.to_string()),
            encrypted_access_token: Set(encrypted_access_token.map(ToOwned::to_owned)),
            token_expires_at: Set(token_expires_at_ms),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&self.write_db)
        .await
        .map_err(map_db)?;
        Ok(to_gsc_connection_record(inserted))
    }

    async fn update_project_gsc_config(
        &self,
        project_id: Uuid,
        site_url: Option<&str>,
        brand_terms: &str,
    ) -> TrackdockResult<Option<ProjectGscConnectionRecord>> {
        let Some(row) = project_gsc_connections::Entity::find()
            .filter(project_gsc_connections::Column::ProjectId.eq(project_id))
            .one(&self.write_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let mut active: project_gsc_connections::ActiveModel = row.into();
        active.site_url = Set(site_url
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned));
        active.brand_terms = Set(brand_terms.trim().to_string());
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&self.write_db).await.map_err(map_db)?;
        Ok(Some(to_gsc_connection_record(updated)))
    }

    async fn delete_project_gsc_connection(&self, project_id: Uuid) -> TrackdockResult<bool> {
        let res = project_gsc_connections::Entity::delete_many()
            .filter(project_gsc_connections::Column::ProjectId.eq(project_id))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn count_users(&self) -> TrackdockResult<u64> {
        users::Entity::find()
            .count(&self.read_db)
            .await
            .map_err(map_db)
    }

    async fn register_user(
        &self,
        email: &str,
        name: &str,
        password_hash: &str,
        invite: Option<&OrgInviteRecord>,
        allow: bool,
        org_name: Option<&str>,
    ) -> TrackdockResult<(UserRecord, bool)> {
        let tx = self.write_db.begin().await.map_err(map_db)?;
        // Lock a stable row even when the users table is empty.
        initialize_state(&tx, "registration_lock", "").await?;
        let first = users::Entity::find().count(&tx).await.map_err(map_db)? == 0;
        if !first && !allow && invite.is_none() {
            return Err(TrackdockError::Unauthorized(
                "public registration is disabled".into(),
            ));
        }
        // First user registered on a fresh instance is atomically promoted to Instance Admin.
        let user = insert_user(&tx, email, name, password_hash, first).await?;
        if let Some(inv) = invite {
            join_invite(&tx, inv, &user).await?;
        } else if first {
            let org = organizations::Entity::find()
                .order_by_asc(organizations::Column::CreatedAt)
                .one(&tx)
                .await
                .map_err(map_db)?
                .ok_or_else(|| TrackdockError::Internal("missing default organization".into()))?;
            if let Some(label) = org_name {
                organizations::Entity::update_many()
                    .col_expr(
                        organizations::Column::Name,
                        sea_orm::sea_query::Expr::value(label.to_owned()),
                    )
                    .filter(organizations::Column::Id.eq(org.id))
                    .exec(&tx)
                    .await
                    .map_err(map_db)?;
            }
            write_member(&tx, org.id, user.id, OrgRole::Owner).await?;
        }
        tx.commit().await.map_err(map_db)?;
        Ok((user, !first && invite.is_none()))
    }
    async fn accept_invite(
        &self,
        inv: &OrgInviteRecord,
        user: &UserRecord,
    ) -> TrackdockResult<OrgRole> {
        let tx = self.write_db.begin().await.map_err(map_db)?;
        let role = join_invite(&tx, inv, user).await?;
        tx.commit().await.map_err(map_db)?;
        Ok(role)
    }
    async fn upgrade_password(&self, id: Uuid, old: &str, new: &str) -> TrackdockResult<()> {
        users::Entity::update_many()
            .col_expr(
                users::Column::PasswordHash,
                sea_orm::sea_query::Expr::value(new.to_owned()),
            )
            .filter(users::Column::Id.eq(id))
            .filter(users::Column::PasswordHash.eq(old))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(())
    }
    async fn create_user(
        &self,
        email: &str,
        name: &str,
        password_hash: &str,
    ) -> TrackdockResult<UserRecord> {
        insert_user(&self.write_db, email, name, password_hash, false).await
    }

    async fn find_user_with_hash(
        &self,
        email: &str,
    ) -> TrackdockResult<Option<(UserRecord, String)>> {
        let normalized = email.trim().to_ascii_lowercase();
        let row = users::Entity::find()
            .filter(users::Column::Email.eq(normalized))
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(|u| {
            let pw = u.password_hash.clone();
            (to_user_record(u), pw)
        }))
    }

    async fn get_user_with_hash(
        &self,
        user_id: Uuid,
    ) -> TrackdockResult<Option<(UserRecord, String)>> {
        let row = users::Entity::find_by_id(user_id)
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(|u| {
            let pw = u.password_hash.clone();
            (to_user_record(u), pw)
        }))
    }

    async fn get_user(&self, user_id: Uuid) -> TrackdockResult<Option<UserRecord>> {
        let row = users::Entity::find_by_id(user_id)
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_user_record))
    }

    async fn update_user_name(
        &self,
        user_id: Uuid,
        name: &str,
    ) -> TrackdockResult<Option<UserRecord>> {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(TrackdockError::InvalidInput("name must not be empty".into()));
        }
        let Some(existing) = users::Entity::find_by_id(user_id)
            .one(&self.write_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let mut active: users::ActiveModel = existing.into();
        active.name = Set(trimmed.to_string());
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&self.write_db).await.map_err(map_db)?;
        Ok(Some(to_user_record(updated)))
    }

    async fn set_user_password(
        &self,
        user_id: Uuid,
        new_password_hash: &str,
    ) -> TrackdockResult<bool> {
        let now = Utc::now().timestamp_millis();
        let res = users::Entity::update_many()
            .col_expr(
                users::Column::PasswordHash,
                sea_orm::sea_query::Expr::value(new_password_hash.to_owned()),
            )
            .col_expr(users::Column::UpdatedAt, sea_orm::sea_query::Expr::value(now))
            .filter(users::Column::Id.eq(user_id))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn list_user_oauth_accounts(
        &self,
        user_id: Uuid,
    ) -> TrackdockResult<Vec<UserOAuthAccountRecord>> {
        let rows = user_oauth_accounts::Entity::find()
            .filter(user_oauth_accounts::Column::UserId.eq(user_id))
            .order_by_asc(user_oauth_accounts::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_user_oauth_account_record).collect())
    }

    async fn find_user_by_oauth_identity(
        &self,
        provider: &str,
        provider_user_id: &str,
    ) -> TrackdockResult<Option<UserRecord>> {
        let norm_provider = provider.trim().to_ascii_lowercase();
        let norm_sub = provider_user_id.trim();
        if norm_provider.is_empty() || norm_sub.is_empty() {
            return Ok(None);
        }
        let Some(link) = user_oauth_accounts::Entity::find()
            .filter(user_oauth_accounts::Column::Provider.eq(norm_provider))
            .filter(user_oauth_accounts::Column::ProviderUserId.eq(norm_sub))
            .one(&self.read_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let row = users::Entity::find_by_id(link.user_id)
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_user_record))
    }

    async fn link_user_oauth_account(
        &self,
        user_id: Uuid,
        provider: &str,
        provider_user_id: &str,
        provider_email: Option<&str>,
        provider_username: Option<&str>,
    ) -> TrackdockResult<LinkOAuthResult> {
        let norm_provider = provider.trim().to_ascii_lowercase();
        let norm_sub = provider_user_id.trim().to_string();
        if norm_provider.is_empty() || norm_sub.is_empty() {
            return Err(TrackdockError::InvalidInput(
                "provider and provider_user_id are required".into(),
            ));
        }
        let norm_email = provider_email
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());
        let norm_username = provider_username
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let now = Utc::now().timestamp_millis();

        let tx = self.write_db.begin().await.map_err(map_db)?;

        // 1. Check whether this external identity is already linked.
        if let Some(existing_by_ext) = user_oauth_accounts::Entity::find()
            .filter(user_oauth_accounts::Column::Provider.eq(&norm_provider))
            .filter(user_oauth_accounts::Column::ProviderUserId.eq(&norm_sub))
            .one(&tx)
            .await
            .map_err(map_db)?
        {
            if existing_by_ext.user_id != user_id {
                return Ok(LinkOAuthResult::AlreadyLinkedToOtherUser);
            }
            let mut active: user_oauth_accounts::ActiveModel = existing_by_ext.into();
            active.provider_email = Set(norm_email);
            active.provider_username = Set(norm_username);
            active.updated_at = Set(now);
            let updated = active.update(&tx).await.map_err(map_db)?;
            tx.commit().await.map_err(map_db)?;
            return Ok(LinkOAuthResult::Linked(to_user_oauth_account_record(
                updated,
            )));
        }

        // 2. Check whether this user already linked a different account for the same provider.
        if let Some(existing_by_user) = user_oauth_accounts::Entity::find()
            .filter(user_oauth_accounts::Column::UserId.eq(user_id))
            .filter(user_oauth_accounts::Column::Provider.eq(&norm_provider))
            .one(&tx)
            .await
            .map_err(map_db)?
        {
            if existing_by_user.provider_user_id != norm_sub {
                return Ok(LinkOAuthResult::ProviderAlreadyLinked);
            }
        }

        // 3. Insert new link row.
        let inserted = user_oauth_accounts::ActiveModel {
            id: Set(Uuid::now_v7()),
            user_id: Set(user_id),
            provider: Set(norm_provider),
            provider_user_id: Set(norm_sub),
            provider_email: Set(norm_email),
            provider_username: Set(norm_username),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&tx)
        .await
        .map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;
        Ok(LinkOAuthResult::Linked(to_user_oauth_account_record(
            inserted,
        )))
    }

    async fn unlink_user_oauth_account(
        &self,
        user_id: Uuid,
        provider: &str,
    ) -> TrackdockResult<bool> {
        let norm_provider = provider.trim().to_ascii_lowercase();
        if norm_provider.is_empty() {
            return Ok(false);
        }

        // Lockout guard runs inside the write transaction so concurrent unlink calls cannot
        // strip a passwordless user's final sign-in method.
        let tx = self.write_db.begin().await.map_err(map_db)?;
        let Some(user) = users::Entity::find_by_id(user_id)
            .one(&tx)
            .await
            .map_err(map_db)?
        else {
            return Ok(false);
        };
        let links = user_oauth_accounts::Entity::find()
            .filter(user_oauth_accounts::Column::UserId.eq(user_id))
            .all(&tx)
            .await
            .map_err(map_db)?;
        let Some(target) = links.iter().find(|l| l.provider == norm_provider) else {
            return Ok(false);
        };
        let has_password = !user.password_hash.starts_with("oauth-disabled:");
        let remaining_links = links.iter().filter(|l| l.id != target.id).count();
        if !has_password && remaining_links == 0 {
            return Err(TrackdockError::InvalidInput(
                "cannot unlink your only sign-in method; set a password or link another provider first"
                    .into(),
            ));
        }

        let res = user_oauth_accounts::Entity::delete_by_id(target.id)
            .exec(&tx)
            .await
            .map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn list_all_orgs(&self) -> TrackdockResult<Vec<OrganizationRecord>> {
        let rows = organizations::Entity::find()
            .order_by_asc(organizations::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(rows.into_iter().map(to_org_record).collect())
    }

    async fn list_user_orgs(&self, user_id: Uuid) -> TrackdockResult<Vec<OrgMembershipSummary>> {
        let rows = org_members::Entity::find()
            .filter(org_members::Column::UserId.eq(user_id))
            .find_also_related(organizations::Entity)
            .order_by_asc(org_members::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;

        let mut out = Vec::with_capacity(rows.len());
        for (member, org_opt) in rows {
            if let Some(org) = org_opt {
                out.push(OrgMembershipSummary {
                    org: to_org_record(org),
                    role: parse_org_role(&member.role)?,
                });
            }
        }
        Ok(out)
    }

    async fn get_org(&self, org_id: Uuid) -> TrackdockResult<Option<OrganizationRecord>> {
        let row = organizations::Entity::find_by_id(org_id)
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        Ok(row.map(to_org_record))
    }

    async fn create_org(
        &self,
        name: &str,
        owner_user_id: Uuid,
    ) -> TrackdockResult<(OrganizationRecord, ProjectRecord, CreatedClient)> {
        let now = Utc::now().timestamp_millis();
        let org_id = Uuid::now_v7();
        let slug = self.allocate_org_slug(name).await?;

        let tx = self.write_db.begin().await.map_err(map_db)?;
        let org = organizations::ActiveModel {
            id: Set(org_id),
            name: Set(name.to_string()),
            slug: Set(slug),
            plan: Set("self_hosted".to_string()),
            status: Set("active".to_string()),
            monthly_event_limit: Set(None),
            retention_days: Set(None),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(&tx)
        .await
        .map_err(map_db)?;

        org_members::ActiveModel {
            org_id: Set(org_id),
            user_id: Set(owner_user_id),
            role: Set("owner".to_string()),
            created_at: Set(now),
        }
        .insert(&tx)
        .await
        .map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;

        let (project, client) = self
            .create_project_in_org(
                org_id,
                ProjectSettings {
                    name: "Default Project",
                    project_type: ProjectType::Web,
                    timezone: None,
                    domain: "",
                    cors_origins: &["*".into()],
                    retention_days: 365,
                },
            )
            .await?;

        Ok((to_org_record(org), project, client))
    }

    async fn update_org(
        &self,
        org_id: Uuid,
        name: &str,
    ) -> TrackdockResult<Option<OrganizationRecord>> {
        let Some(existing) = organizations::Entity::find_by_id(org_id)
            .one(&self.write_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let mut active: organizations::ActiveModel = existing.into();
        active.name = Set(name.to_string());
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&self.write_db).await.map_err(map_db)?;
        Ok(Some(to_org_record(updated)))
    }

    async fn delete_org(&self, org_id: Uuid) -> TrackdockResult<bool> {
        let res = organizations::Entity::delete_by_id(org_id)
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn get_member_role(
        &self,
        org_id: Uuid,
        user_id: Uuid,
    ) -> TrackdockResult<Option<OrgRole>> {
        let row = org_members::Entity::find_by_id((org_id, user_id))
            .one(&self.read_db)
            .await
            .map_err(map_db)?;
        row.map(|m| parse_org_role(&m.role)).transpose()
    }

    async fn list_org_members(&self, org_id: Uuid) -> TrackdockResult<Vec<OrgMemberRecord>> {
        let rows = org_members::Entity::find()
            .filter(org_members::Column::OrgId.eq(org_id))
            .find_also_related(users::Entity)
            .order_by_asc(org_members::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;

        let mut out = Vec::with_capacity(rows.len());
        for (member, user_opt) in rows {
            if let Some(user) = user_opt {
                out.push(OrgMemberRecord {
                    org_id: member.org_id,
                    user_id: member.user_id,
                    email: user.email,
                    name: user.name,
                    role: parse_org_role(&member.role)?,
                    created_at_ms: member.created_at,
                });
            }
        }
        Ok(out)
    }

    async fn upsert_org_member(
        &self,
        org_id: Uuid,
        user_id: Uuid,
        role: OrgRole,
    ) -> TrackdockResult<()> {
        let tx = self.write_db.begin().await.map_err(map_db)?;
        lock_membership(&tx, org_id, user_id, role != OrgRole::Owner).await?;
        write_member(&tx, org_id, user_id, role).await?;
        tx.commit().await.map_err(map_db)
    }

    async fn remove_org_member(&self, org_id: Uuid, user_id: Uuid) -> TrackdockResult<bool> {
        let tx = self.write_db.begin().await.map_err(map_db)?;
        lock_membership(&tx, org_id, user_id, true).await?;
        let res = org_members::Entity::delete_by_id((org_id, user_id))
            .exec(&tx)
            .await
            .map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn count_org_owners(&self, org_id: Uuid) -> TrackdockResult<u64> {
        org_members::Entity::find()
            .filter(org_members::Column::OrgId.eq(org_id))
            .filter(org_members::Column::Role.eq("owner"))
            .count(&self.read_db)
            .await
            .map_err(map_db)
    }

    async fn list_org_invites(&self, org_id: Uuid) -> TrackdockResult<Vec<OrgInviteRecord>> {
        let rows = org_invitations::Entity::find()
            .filter(org_invitations::Column::OrgId.eq(org_id))
            .filter(org_invitations::Column::AcceptedAt.is_null())
            .find_also_related(organizations::Entity)
            .order_by_desc(org_invitations::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;

        let mut out = Vec::with_capacity(rows.len());
        for (inv, org_opt) in rows {
            out.push(OrgInviteRecord {
                id: inv.id,
                org_id: inv.org_id,
                org_name: org_opt.map(|o| o.name).unwrap_or_default(),
                email: inv.email,
                role: parse_org_role(&inv.role)?,
                token: inv.token,
                invited_by: inv.invited_by,
                expires_at_ms: inv.expires_at,
                accepted_at_ms: inv.accepted_at,
                created_at_ms: inv.created_at,
            });
        }
        Ok(out)
    }

    async fn create_org_invite(
        &self,
        org_id: Uuid,
        email: &str,
        role: OrgRole,
        invited_by: Option<Uuid>,
        expires_at_ms: i64,
    ) -> TrackdockResult<OrgInviteRecord> {
        let tx = self.write_db.begin().await.map_err(map_db)?;
        // Membership changes lock the same organization in lock_membership.
        let org = organizations::Entity::find_by_id(org_id)
            .lock_exclusive()
            .one(&tx)
            .await
            .map_err(map_db)?
            .ok_or_else(|| TrackdockError::NotFound("organization not found".into()))?;
        let normalized_email = email.trim().to_ascii_lowercase();
        if org_members::Entity::find()
            .inner_join(users::Entity)
            .filter(org_members::Column::OrgId.eq(org_id))
            .filter(users::Column::Email.eq(&normalized_email))
            .one(&tx)
            .await
            .map_err(map_db)?
            .is_some()
        {
            return Err(TrackdockError::InvalidInput(
                "user is already a member of this organization".into(),
            ));
        }
        let id = Uuid::now_v7();
        let now = Utc::now().timestamp_millis();
        let token = format!("inv_{}", Uuid::new_v4().simple());

        org_invitations::ActiveModel {
            id: Set(id),
            org_id: Set(org_id),
            email: Set(normalized_email.clone()),
            role: Set(role.as_str().to_string()),
            token: Set(token.clone()),
            invited_by: Set(invited_by),
            expires_at: Set(expires_at_ms),
            accepted_at: Set(None),
            created_at: Set(now),
        }
        .insert(&tx)
        .await
        .map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;

        Ok(OrgInviteRecord {
            id,
            org_id,
            org_name: org.name,
            email: normalized_email,
            role,
            token,
            invited_by,
            expires_at_ms,
            accepted_at_ms: None,
            created_at_ms: now,
        })
    }

    async fn resolve_org_invite(&self, token: &str) -> TrackdockResult<Option<OrgInviteRecord>> {
        let row = org_invitations::Entity::find()
            .filter(org_invitations::Column::Token.eq(token))
            .find_also_related(organizations::Entity)
            .one(&self.read_db)
            .await
            .map_err(map_db)?;

        row.map(|(inv, org_opt)| {
            Ok(OrgInviteRecord {
                id: inv.id,
                org_id: inv.org_id,
                org_name: org_opt.map(|o| o.name).unwrap_or_default(),
                email: inv.email,
                role: parse_org_role(&inv.role)?,
                token: inv.token,
                invited_by: inv.invited_by,
                expires_at_ms: inv.expires_at,
                accepted_at_ms: inv.accepted_at,
                created_at_ms: inv.created_at,
            })
        })
        .transpose()
    }

    async fn mark_org_invite_accepted(&self, invite_id: Uuid) -> TrackdockResult<bool> {
        let now = Utc::now().timestamp_millis();
        // Atomic single-use claim: only succeeds if the invitation has not been accepted yet.
        let res = org_invitations::Entity::update_many()
            .col_expr(
                org_invitations::Column::AcceptedAt,
                sea_orm::sea_query::Expr::value(now),
            )
            .filter(org_invitations::Column::Id.eq(invite_id))
            .filter(org_invitations::Column::ExpiresAt.gt(now))
            .filter(org_invitations::Column::AcceptedAt.is_null())
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn delete_org_invite(&self, org_id: Uuid, invite_id: Uuid) -> TrackdockResult<bool> {
        let res = org_invitations::Entity::delete_many()
            .filter(org_invitations::Column::Id.eq(invite_id))
            .filter(org_invitations::Column::OrgId.eq(org_id))
            .exec(&self.write_db)
            .await
            .map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn list_admin_org_summaries(&self) -> TrackdockResult<Vec<AdminOrgSummary>> {
        let orgs = organizations::Entity::find()
            .order_by_asc(organizations::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        let members = org_members::Entity::find()
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        let projs = projects::Entity::find()
            .all(&self.read_db)
            .await
            .map_err(map_db)?;

        let mut member_counts: HashMap<Uuid, u64> = HashMap::new();
        for m in members {
            *member_counts.entry(m.org_id).or_insert(0) += 1;
        }
        let mut org_projects: HashMap<Uuid, Vec<Uuid>> = HashMap::new();
        for p in projs {
            org_projects.entry(p.org_id).or_default().push(p.id);
        }

        Ok(orgs
            .into_iter()
            .map(|o| {
                let id = o.id;
                let project_ids = org_projects.remove(&id).unwrap_or_default();
                let project_count = project_ids.len() as u64;
                let member_count = member_counts.get(&id).copied().unwrap_or(0);
                AdminOrgSummary {
                    org: to_org_record(o),
                    member_count,
                    project_count,
                    project_ids,
                }
            })
            .collect())
    }

    async fn list_admin_user_summaries(&self) -> TrackdockResult<Vec<AdminUserSummary>> {
        let all_users = users::Entity::find()
            .order_by_asc(users::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        let all_orgs = organizations::Entity::find()
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        let all_members = org_members::Entity::find()
            .order_by_asc(org_members::Column::CreatedAt)
            .all(&self.read_db)
            .await
            .map_err(map_db)?;

        let org_map: HashMap<Uuid, (String, String)> = all_orgs
            .into_iter()
            .map(|o| (o.id, (o.name, o.slug)))
            .collect();
        let mut memberships: HashMap<Uuid, Vec<AdminUserOrgRef>> = HashMap::new();
        for m in all_members {
            if let Some((org_name, org_slug)) = org_map.get(&m.org_id) {
                if let Ok(role) = parse_org_role(&m.role) {
                    memberships.entry(m.user_id).or_default().push(AdminUserOrgRef {
                        org_id: m.org_id,
                        org_name: org_name.clone(),
                        org_slug: org_slug.clone(),
                        role,
                    });
                }
            }
        }

        Ok(all_users
            .into_iter()
            .map(|u| {
                let id = u.id;
                let orgs = memberships.remove(&id).unwrap_or_default();
                let org_count = orgs.len() as u64;
                AdminUserSummary {
                    user: to_user_record(u),
                    org_count,
                    orgs,
                }
            })
            .collect())
    }

    async fn admin_update_org(
        &self,
        org_id: Uuid,
        patch: &AdminOrgUpdate,
    ) -> TrackdockResult<Option<OrganizationRecord>> {
        let Some(existing) = organizations::Entity::find_by_id(org_id)
            .one(&self.write_db)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };
        let mut active: organizations::ActiveModel = existing.into();
        if let Some(ref name) = patch.name {
            active.name = Set(name.clone());
        }
        if let Some(ref plan) = patch.plan {
            active.plan = Set(plan.clone());
        }
        if let Some(ref status) = patch.status {
            active.status = Set(status.clone());
        }
        if let Some(limit) = patch.monthly_event_limit {
            active.monthly_event_limit = Set(limit);
        }
        if let Some(retention) = patch.retention_days {
            active.retention_days = Set(retention);
        }
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&self.write_db).await.map_err(map_db)?;
        Ok(Some(to_org_record(updated)))
    }

    async fn admin_update_user(
        &self,
        user_id: Uuid,
        actor_id: Uuid,
        patch: &AdminUserUpdate,
    ) -> TrackdockResult<Option<UserRecord>> {
        let tx = self.write_db.begin().await.map_err(map_db)?;
        // Serialize instance-admin mutations so concurrent demotions/disables can never leave zero active admins.
        initialize_state(&tx, "instance_admin_lock", "").await?;
        system_state::Entity::update_many()
            .col_expr(
                system_state::Column::UpdatedAt,
                sea_orm::sea_query::Expr::value(Utc::now().timestamp_millis()),
            )
            .filter(system_state::Column::Key.eq("instance_admin_lock"))
            .exec(&tx)
            .await
            .map_err(map_db)?;

        let Some(existing) = users::Entity::find_by_id(user_id)
            .one(&tx)
            .await
            .map_err(map_db)?
        else {
            return Ok(None);
        };

        let next_admin = patch.is_instance_admin.unwrap_or(existing.is_instance_admin);
        let next_disabled = match patch.disabled {
            Some(true) => Some(existing.disabled_at.unwrap_or_else(|| Utc::now().timestamp_millis())),
            Some(false) => None,
            None => existing.disabled_at,
        };

        if user_id == actor_id && next_disabled.is_some() {
            return Err(TrackdockError::InvalidInput(
                "cannot disable your own account".into(),
            ));
        }
        if user_id == actor_id && !next_admin {
            return Err(TrackdockError::InvalidInput(
                "cannot revoke your own instance admin role".into(),
            ));
        }

        let was_active_admin = existing.is_instance_admin && existing.disabled_at.is_none();
        let will_be_active_admin = next_admin && next_disabled.is_none();
        if was_active_admin && !will_be_active_admin {
            let active_admins = users::Entity::find()
                .filter(users::Column::IsInstanceAdmin.eq(true))
                .filter(users::Column::DisabledAt.is_null())
                .count(&tx)
                .await
                .map_err(map_db)?;
            if active_admins <= 1 {
                return Err(TrackdockError::InvalidInput(
                    "cannot demote or disable the last active instance admin".into(),
                ));
            }
        }

        let mut active: users::ActiveModel = existing.into();
        active.is_instance_admin = Set(next_admin);
        active.disabled_at = Set(next_disabled);
        active.updated_at = Set(Utc::now().timestamp_millis());
        let updated = active.update(&tx).await.map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;
        Ok(Some(to_user_record(updated)))
    }

    async fn admin_delete_user(&self, user_id: Uuid, actor_id: Uuid) -> TrackdockResult<bool> {
        if user_id == actor_id {
            return Err(TrackdockError::InvalidInput(
                "cannot delete your own account".into(),
            ));
        }
        let tx = self.write_db.begin().await.map_err(map_db)?;
        initialize_state(&tx, "instance_admin_lock", "").await?;
        system_state::Entity::update_many()
            .col_expr(
                system_state::Column::UpdatedAt,
                sea_orm::sea_query::Expr::value(Utc::now().timestamp_millis()),
            )
            .filter(system_state::Column::Key.eq("instance_admin_lock"))
            .exec(&tx)
            .await
            .map_err(map_db)?;

        let Some(existing) = users::Entity::find_by_id(user_id)
            .one(&tx)
            .await
            .map_err(map_db)?
        else {
            return Ok(false);
        };
        if existing.is_instance_admin && existing.disabled_at.is_none() {
            let active_admins = users::Entity::find()
                .filter(users::Column::IsInstanceAdmin.eq(true))
                .filter(users::Column::DisabledAt.is_null())
                .count(&tx)
                .await
                .map_err(map_db)?;
            if active_admins <= 1 {
                return Err(TrackdockError::InvalidInput(
                    "cannot delete the last active instance admin".into(),
                ));
            }
        }
        // Explicitly clear linked OAuth accounts before deleting the user so SQLite
        // connections without `PRAGMA foreign_keys = ON` never leave orphaned links.
        user_oauth_accounts::Entity::delete_many()
            .filter(user_oauth_accounts::Column::UserId.eq(user_id))
            .exec(&tx)
            .await
            .map_err(map_db)?;
        let res = users::Entity::delete_by_id(user_id)
            .exec(&tx)
            .await
            .map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;
        Ok(res.rows_affected > 0)
    }

    async fn get_instance_settings(
        &self,
        default_allow_registration: bool,
        default_allow_invitation: bool,
    ) -> TrackdockResult<InstanceSettings> {
        let rows = system_state::Entity::find()
            .filter(
                system_state::Column::Key
                    .is_in(["instance.allow_registration", "instance.allow_invitation"]),
            )
            .all(&self.read_db)
            .await
            .map_err(map_db)?;
        let mut allow_reg_override = None;
        let mut allow_inv_override = None;
        for row in rows {
            match row.key.as_str() {
                "instance.allow_registration" => {
                    allow_reg_override = Some(row.value.eq_ignore_ascii_case("true"));
                }
                "instance.allow_invitation" => {
                    allow_inv_override = Some(row.value.eq_ignore_ascii_case("true"));
                }
                _ => {}
            }
        }
        Ok(InstanceSettings {
            allow_registration: allow_reg_override.unwrap_or(default_allow_registration),
            allow_invitation: allow_inv_override.unwrap_or(default_allow_invitation),
            allow_registration_overridden: allow_reg_override.is_some(),
            allow_invitation_overridden: allow_inv_override.is_some(),
        })
    }

    async fn update_instance_settings(
        &self,
        allow_registration: Option<bool>,
        allow_invitation: Option<bool>,
        default_allow_registration: bool,
        default_allow_invitation: bool,
    ) -> TrackdockResult<InstanceSettings> {
        let now = Utc::now().timestamp_millis();
        let tx = self.write_db.begin().await.map_err(map_db)?;
        for (key, val) in [
            ("instance.allow_registration", allow_registration),
            ("instance.allow_invitation", allow_invitation),
        ] {
            if let Some(flag) = val {
                let s = if flag { "true" } else { "false" }.to_string();
                system_state::Entity::insert(system_state::ActiveModel {
                    key: Set(key.to_string()),
                    value: Set(s),
                    updated_at: Set(now),
                })
                .on_conflict(
                    OnConflict::column(system_state::Column::Key)
                        .update_columns([
                            system_state::Column::Value,
                            system_state::Column::UpdatedAt,
                        ])
                        .to_owned(),
                )
                .exec(&tx)
                .await
                .map_err(map_db)?;
            }
        }
        tx.commit().await.map_err(map_db)?;
        self.get_instance_settings(default_allow_registration, default_allow_invitation)
            .await
    }

    async fn export_metadata_snapshot(&self) -> TrackdockResult<Value> {
        Ok(json!({
            "event_receipts": event_receipts::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "analytics_groups": analytics_groups::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "system_state": system_state::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "organizations": organizations::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "users": users::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "user_oauth_accounts": user_oauth_accounts::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "org_members": org_members::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "org_invitations": org_invitations::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "projects": projects::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "clients": clients::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "dashboards": dashboards::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "chart_reports": chart_reports::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "alert_rules": alert_rules::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "alert_deliveries": alert_deliveries::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "share_links": share_links::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "project_widgets": project_widgets::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "project_payment_webhooks": project_payment_webhooks::Entity::find().all(&self.read_db).await.map_err(map_db)?,
            "project_gsc_connections": project_gsc_connections::Entity::find().all(&self.read_db).await.map_err(map_db)?,
        }))
    }

    async fn import_metadata_snapshot(&self, snapshot: &Value) -> TrackdockResult<usize> {
        let parse_vec = |field: &str| -> Value {
            snapshot.get(field).cloned().unwrap_or_else(|| json!([]))
        };
        let groups: Vec<analytics_groups::Model> = serde_json::from_value(parse_vec("analytics_groups"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot analytics_groups: {e}")))?;
        let receipts: Vec<event_receipts::Model> = serde_json::from_value(parse_vec("event_receipts"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot event_receipts: {e}")))?;
        let sys: Vec<system_state::Model> = serde_json::from_value(parse_vec("system_state"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot system_state: {e}")))?;
        let orgs: Vec<organizations::Model> = serde_json::from_value(parse_vec("organizations"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot organizations: {e}")))?;
        let usrs: Vec<users::Model> = serde_json::from_value(parse_vec("users"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot users: {e}")))?;
        let oauth_links: Vec<user_oauth_accounts::Model> =
            serde_json::from_value(parse_vec("user_oauth_accounts")).map_err(|e| {
                TrackdockError::InvalidInput(format!("snapshot user_oauth_accounts: {e}"))
            })?;
        let mems: Vec<org_members::Model> = serde_json::from_value(parse_vec("org_members"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot org_members: {e}")))?;
        let invs: Vec<org_invitations::Model> = serde_json::from_value(parse_vec("org_invitations"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot org_invitations: {e}")))?;
        let projs: Vec<projects::Model> = serde_json::from_value(parse_vec("projects"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot projects: {e}")))?;
        for project in &projs {
            trackdock_core::validate_timezone(&project.timezone)?;
        }
        let clis: Vec<clients::Model> = serde_json::from_value(parse_vec("clients"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot clients: {e}")))?;
        let dashes: Vec<dashboards::Model> = serde_json::from_value(parse_vec("dashboards"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot dashboards: {e}")))?;
        let charts: Vec<chart_reports::Model> = serde_json::from_value(parse_vec("chart_reports"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot chart_reports: {e}")))?;
        let alerts: Vec<alert_rules::Model> = serde_json::from_value(parse_vec("alert_rules"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot alert_rules: {e}")))?;
        let deliveries: Vec<alert_deliveries::Model> =
            serde_json::from_value(parse_vec("alert_deliveries"))
                .map_err(|e| TrackdockError::InvalidInput(format!("snapshot alert_deliveries: {e}")))?;
        let shares: Vec<share_links::Model> = serde_json::from_value(parse_vec("share_links"))
            .map_err(|e| TrackdockError::InvalidInput(format!("snapshot share_links: {e}")))?;
        let widgets: Vec<project_widgets::Model> =
            serde_json::from_value(parse_vec("project_widgets")).map_err(|e| {
                TrackdockError::InvalidInput(format!("snapshot project_widgets: {e}"))
            })?;
        let payment_webhooks: Vec<project_payment_webhooks::Model> =
            serde_json::from_value(parse_vec("project_payment_webhooks")).map_err(|e| {
                TrackdockError::InvalidInput(format!("snapshot project_payment_webhooks: {e}"))
            })?;
        let gsc_connections: Vec<project_gsc_connections::Model> =
            serde_json::from_value(parse_vec("project_gsc_connections")).map_err(|e| {
                TrackdockError::InvalidInput(format!("snapshot project_gsc_connections: {e}"))
            })?;

        let project_count = projs.len();
        let tx = self.write_db.begin().await.map_err(map_db)?;

        for row in sys {
            let am: system_state::ActiveModel = row.into();
            let _ = system_state::Entity::insert(am)
                .on_conflict(OnConflict::column(system_state::Column::Key).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in orgs {
            let am: organizations::ActiveModel = row.into();
            let _ = organizations::Entity::insert(am)
                .on_conflict(OnConflict::column(organizations::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in usrs {
            let am: users::ActiveModel = row.into();
            let _ = users::Entity::insert(am)
                .on_conflict(OnConflict::column(users::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in oauth_links {
            let am: user_oauth_accounts::ActiveModel = row.into();
            let _ = user_oauth_accounts::Entity::insert(am)
                .on_conflict(
                    OnConflict::column(user_oauth_accounts::Column::Id)
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&tx)
                .await;
        }
        for row in mems {
            let am: org_members::ActiveModel = row.into();
            let _ = org_members::Entity::insert(am)
                .on_conflict(
                    OnConflict::columns([org_members::Column::OrgId, org_members::Column::UserId])
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&tx)
                .await;
        }
        for row in invs {
            let am: org_invitations::ActiveModel = row.into();
            let _ = org_invitations::Entity::insert(am)
                .on_conflict(OnConflict::column(org_invitations::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in projs {
            let am: projects::ActiveModel = row.into();
            let _ = projects::Entity::insert(am)
                .on_conflict(OnConflict::column(projects::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in receipts {
            use event_receipts::Column::{EventId, ProjectId};
            event_receipts::Entity::insert(event_receipts::ActiveModel::from(row))
                .on_conflict(OnConflict::columns([ProjectId, EventId]).do_nothing().to_owned())
                .exec_without_returning(&tx)
                .await
                .map_err(map_db)?;
        }
        for row in groups {
            use analytics_groups::Column::{GroupId, ProjectId};
            let am: analytics_groups::ActiveModel = row.into();
            analytics_groups::Entity::insert(am)
                .on_conflict(
                    OnConflict::columns([ProjectId, GroupId])
                        .do_nothing()
                        .to_owned(),
                )
                .exec_without_returning(&tx)
                .await
                .map_err(map_db)?;
        }
        for row in clis {
            let am: clients::ActiveModel = row.into();
            let _ = clients::Entity::insert(am)
                .on_conflict(OnConflict::column(clients::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in dashes {
            let am: dashboards::ActiveModel = row.into();
            let _ = dashboards::Entity::insert(am)
                .on_conflict(OnConflict::column(dashboards::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in charts {
            let am: chart_reports::ActiveModel = row.into();
            let _ = chart_reports::Entity::insert(am)
                .on_conflict(OnConflict::column(chart_reports::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in alerts {
            let am: alert_rules::ActiveModel = row.into();
            let _ = alert_rules::Entity::insert(am)
                .on_conflict(OnConflict::column(alert_rules::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in deliveries {
            let am: alert_deliveries::ActiveModel = row.into();
            let _ = alert_deliveries::Entity::insert(am)
                .on_conflict(
                    OnConflict::column(alert_deliveries::Column::Id)
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&tx)
                .await;
        }
        for row in shares {
            let am: share_links::ActiveModel = row.into();
            let _ = share_links::Entity::insert(am)
                .on_conflict(OnConflict::column(share_links::Column::Id).do_nothing().to_owned())
                .exec(&tx)
                .await;
        }
        for row in widgets {
            let am: project_widgets::ActiveModel = row.into();
            let _ = project_widgets::Entity::insert(am)
                .on_conflict(
                    OnConflict::column(project_widgets::Column::Id)
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&tx)
                .await;
        }
        for row in payment_webhooks {
            let am: project_payment_webhooks::ActiveModel = row.into();
            let _ = project_payment_webhooks::Entity::insert(am)
                .on_conflict(
                    OnConflict::column(project_payment_webhooks::Column::Id)
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&tx)
                .await;
        }
        for row in gsc_connections {
            let am: project_gsc_connections::ActiveModel = row.into();
            let _ = project_gsc_connections::Entity::insert(am)
                .on_conflict(
                    OnConflict::column(project_gsc_connections::Column::Id)
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&tx)
                .await;
        }

        tx.commit().await.map_err(map_db)?;
        Ok(project_count)
    }
}

/// Delegates all `MetadataStore` trait methods from a store wrapper struct (`SqliteStore`, `PgStore`)
/// to its embedded `SeaOrmMetadataStore` field.
#[macro_export]
macro_rules! delegate_metadata_store {
    ($store:ty, $field:ident) => {
        impl $store {
            pub fn with_anonymous_dashboard(mut self, enabled: bool) -> Self {
                self.$field = self.$field.with_anonymous_dashboard(enabled);
                self
            }
        }

        #[async_trait::async_trait]
        impl trackdock_core::MetadataStore for $store {
            async fn claim_event_id(
                &self,
                project_id: uuid::Uuid,
                receipt_id: uuid::Uuid,
                created_at_ms: i64,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::EventClaim>> {
                self.$field.claim_event_id(project_id, receipt_id, created_at_ms).await
            }
            async fn finish_event_claim(
                &self,
                project_id: uuid::Uuid,
                receipt_id: uuid::Uuid,
                claim: trackdock_core::EventClaim,
                accepted: bool,
            ) -> trackdock_core::TrackdockResult<()> {
                self.$field.finish_event_claim(project_id, receipt_id, claim, accepted).await
            }
            async fn prune_event_receipts(&self, now_ms: i64) -> trackdock_core::TrackdockResult<()> {
                self.$field.prune_event_receipts(now_ms).await
            }
            async fn resolve_client(
                &self,
                client_id: &str,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ClientRecord>> {
                self.$field.resolve_client(client_id).await
            }
            async fn get_project(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ProjectRecord>> {
                self.$field.get_project(project_id).await
            }
            async fn list_projects(
                &self,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::ProjectRecord>> {
                self.$field.list_projects().await
            }
            async fn list_projects_for_org(
                &self,
                org_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::ProjectRecord>> {
                self.$field.list_projects_for_org(org_id).await
            }
            async fn list_projects_for_user(
                &self,
                user_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::ProjectRecord>> {
                self.$field.list_projects_for_user(user_id).await
            }
            async fn create_project(
                &self,
                settings: trackdock_core::ProjectSettings<'_>,
            ) -> trackdock_core::TrackdockResult<(
                trackdock_core::ProjectRecord,
                trackdock_core::CreatedClient,
            )> {
                self.$field.create_project(settings).await
            }
            async fn create_project_in_org(
                &self,
                org_id: uuid::Uuid,
                settings: trackdock_core::ProjectSettings<'_>,
            ) -> trackdock_core::TrackdockResult<(
                trackdock_core::ProjectRecord,
                trackdock_core::CreatedClient,
            )> {
                self.$field.create_project_in_org(org_id, settings).await
            }
            async fn update_project(
                &self,
                project_id: uuid::Uuid,
                settings: trackdock_core::ProjectSettings<'_>,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ProjectRecord>> {
                self.$field.update_project(project_id, settings).await
            }
            async fn transfer_project(
                &self,
                project_id: uuid::Uuid,
                target_org_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ProjectRecord>> {
                self.$field.transfer_project(project_id, target_org_id).await
            }
            async fn delete_project(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.delete_project(project_id).await
            }
            async fn list_clients(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::ClientRecord>> {
                self.$field.list_clients(project_id).await
            }
            async fn set_security(
                &self,
                project: uuid::Uuid,
                policy: serde_json::Value,
            ) -> trackdock_core::TrackdockResult<()> {
                self.$field.set_security(project, policy).await
            }
            async fn update_client(
                &self,
                project: uuid::Uuid,
                id: uuid::Uuid,
                policy: trackdock_core::ClientPolicy,
            ) -> trackdock_core::TrackdockResult<trackdock_core::ClientRecord> {
                self.$field.update_client(project, id, policy).await
            }
            async fn rotate_client(
                &self,
                project: uuid::Uuid,
                id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<trackdock_core::CreatedClient> {
                self.$field.rotate_client(project, id).await
            }
            async fn create_client(
                &self,
                project_id: uuid::Uuid,
                name: &str,
                mode: trackdock_core::ClientMode,
                cors_origins: &[String],
            ) -> trackdock_core::TrackdockResult<trackdock_core::CreatedClient> {
                self.$field
                    .create_client(project_id, name, mode, cors_origins)
                    .await
            }
            async fn revoke_client(
                &self,
                project_id: uuid::Uuid,
                client_record_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.revoke_client(project_id, client_record_id).await
            }
            async fn upsert_analytics_group(
                &self,
                project: uuid::Uuid,
                id: &str,
                data: serde_json::Value,
            ) -> trackdock_core::TrackdockResult<()> {
                self.$field.upsert_analytics_group(project, id, data).await
            }
            async fn analytics_group(
                &self,
                project: uuid::Uuid,
                id: &str,
            ) -> trackdock_core::TrackdockResult<Option<serde_json::Value>> {
                self.$field.analytics_group(project, id).await
            }
            async fn get_system_state(
                &self,
                key: &str,
            ) -> trackdock_core::TrackdockResult<Option<String>> {
                self.$field.get_system_state(key).await
            }
            async fn set_system_state(
                &self,
                key: &str,
                value: &str,
            ) -> trackdock_core::TrackdockResult<()> {
                self.$field.set_system_state(key, value).await
            }
            async fn ensure_default_project(
                &self,
            ) -> trackdock_core::TrackdockResult<trackdock_core::ClientRecord> {
                self.$field.ensure_default_project().await
            }
            async fn list_dashboards(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::DashboardRecord>> {
                self.$field.list_dashboards(project_id).await
            }
            async fn create_dashboard(
                &self,
                project_id: uuid::Uuid,
                name: &str,
                description: &str,
            ) -> trackdock_core::TrackdockResult<trackdock_core::DashboardRecord> {
                self.$field
                    .create_dashboard(project_id, name, description)
                    .await
            }
            async fn update_dashboard(
                &self,
                project_id: uuid::Uuid,
                dashboard_id: uuid::Uuid,
                name: &str,
                description: &str,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::DashboardRecord>> {
                self.$field
                    .update_dashboard(project_id, dashboard_id, name, description)
                    .await
            }
            async fn delete_dashboard(
                &self,
                project_id: uuid::Uuid,
                dashboard_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.delete_dashboard(project_id, dashboard_id).await
            }
            async fn list_charts(
                &self,
                dashboard_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::ChartReportRecord>> {
                self.$field.list_charts(dashboard_id).await
            }
            async fn create_chart(
                &self,
                dashboard_id: uuid::Uuid,
                project_id: uuid::Uuid,
                name: &str,
                chart_type: &str,
                query_spec: &serde_json::Value,
            ) -> trackdock_core::TrackdockResult<trackdock_core::ChartReportRecord> {
                self.$field
                    .create_chart(dashboard_id, project_id, name, chart_type, query_spec)
                    .await
            }
            async fn update_chart(
                &self,
                project_id: uuid::Uuid,
                chart_id: uuid::Uuid,
                name: &str,
                chart_type: &str,
                query_spec: &serde_json::Value,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ChartReportRecord>> {
                self.$field
                    .update_chart(project_id, chart_id, name, chart_type, query_spec)
                    .await
            }
            async fn delete_chart(
                &self,
                project_id: uuid::Uuid,
                chart_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.delete_chart(project_id, chart_id).await
            }
            async fn list_alerts(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::AlertRuleRecord>> {
                self.$field.list_alerts(project_id).await
            }
            async fn list_all_enabled_alerts(
                &self,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::AlertRuleRecord>> {
                self.$field.list_all_enabled_alerts().await
            }
            async fn create_alert(
                &self,
                project_id: uuid::Uuid,
                name: &str,
                kind: &str,
                condition_spec: &serde_json::Value,
                channels_spec: &serde_json::Value,
                cooldown_seconds: u32,
            ) -> trackdock_core::TrackdockResult<trackdock_core::AlertRuleRecord> {
                self.$field
                    .create_alert(
                        project_id,
                        name,
                        kind,
                        condition_spec,
                        channels_spec,
                        cooldown_seconds,
                    )
                    .await
            }
            async fn update_alert(
                &self,
                project_id: uuid::Uuid,
                alert_id: uuid::Uuid,
                enabled: Option<bool>,
                name: Option<&str>,
                condition_spec: Option<&serde_json::Value>,
                channels_spec: Option<&serde_json::Value>,
                cooldown_seconds: Option<u32>,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::AlertRuleRecord>> {
                self.$field
                    .update_alert(
                        project_id,
                        alert_id,
                        enabled,
                        name,
                        condition_spec,
                        channels_spec,
                        cooldown_seconds,
                    )
                    .await
            }
            async fn delete_alert(
                &self,
                project_id: uuid::Uuid,
                alert_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.delete_alert(project_id, alert_id).await
            }
            async fn record_alert_delivery(
                &self,
                alert_id: uuid::Uuid,
                project_id: uuid::Uuid,
                event_name: &str,
                status: &str,
                message: &str,
            ) -> trackdock_core::TrackdockResult<trackdock_core::AlertDeliveryRecord> {
                self.$field
                    .record_alert_delivery(alert_id, project_id, event_name, status, message)
                    .await
            }
            async fn list_alert_deliveries(
                &self,
                project_id: uuid::Uuid,
                limit: u32,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::AlertDeliveryRecord>> {
                self.$field.list_alert_deliveries(project_id, limit).await
            }
            async fn list_share_links(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::ShareLinkRecord>> {
                self.$field.list_share_links(project_id).await
            }
            async fn create_share_link(
                &self,
                project_id: uuid::Uuid,
                dashboard_id: Option<uuid::Uuid>,
                password_hash: Option<&str>,
                expires_at_ms: Option<i64>,
            ) -> trackdock_core::TrackdockResult<trackdock_core::ShareLinkRecord> {
                self.$field
                    .create_share_link(project_id, dashboard_id, password_hash, expires_at_ms)
                    .await
            }
            async fn resolve_share_link(
                &self,
                token: &str,
            ) -> trackdock_core::TrackdockResult<
                Option<(trackdock_core::ShareLinkRecord, Option<String>)>,
            > {
                self.$field.resolve_share_link(token).await
            }
            async fn delete_share_link(
                &self,
                project_id: uuid::Uuid,
                share_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.delete_share_link(project_id, share_id).await
            }
            async fn list_project_widgets(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::ProjectWidgetRecord>> {
                self.$field.list_project_widgets(project_id).await
            }
            async fn upsert_project_widget(
                &self,
                project_id: uuid::Uuid,
                widget_type: trackdock_core::WidgetType,
                enabled: bool,
                options: trackdock_core::WidgetOptions,
            ) -> trackdock_core::TrackdockResult<trackdock_core::ProjectWidgetRecord> {
                self.$field
                    .upsert_project_widget(project_id, widget_type, enabled, options)
                    .await
            }
            async fn resolve_project_widget(
                &self,
                token: &str,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ProjectWidgetRecord>> {
                self.$field.resolve_project_widget(token).await
            }
            async fn list_project_payment_webhooks(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::ProjectPaymentWebhookRecord>> {
                self.$field.list_project_payment_webhooks(project_id).await
            }
            async fn get_project_payment_webhook(
                &self,
                project_id: uuid::Uuid,
                provider: trackdock_core::PaymentWebhookProvider,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ProjectPaymentWebhookRecord>> {
                self.$field
                    .get_project_payment_webhook(project_id, provider)
                    .await
            }
            async fn upsert_project_payment_webhook(
                &self,
                project_id: uuid::Uuid,
                provider: trackdock_core::PaymentWebhookProvider,
                signing_secret: &str,
                secret_hint: &str,
            ) -> trackdock_core::TrackdockResult<trackdock_core::ProjectPaymentWebhookRecord> {
                self.$field
                    .upsert_project_payment_webhook(project_id, provider, signing_secret, secret_hint)
                    .await
            }
            async fn delete_project_payment_webhook(
                &self,
                project_id: uuid::Uuid,
                provider: trackdock_core::PaymentWebhookProvider,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field
                    .delete_project_payment_webhook(project_id, provider)
                    .await
            }
            async fn get_project_gsc_connection(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ProjectGscConnectionRecord>> {
                self.$field.get_project_gsc_connection(project_id).await
            }
            async fn upsert_project_gsc_connection(
                &self,
                project_id: uuid::Uuid,
                google_email: &str,
                site_url: Option<&str>,
                brand_terms: &str,
                encrypted_refresh_token: &str,
                encrypted_access_token: Option<&str>,
                token_expires_at_ms: Option<i64>,
            ) -> trackdock_core::TrackdockResult<trackdock_core::ProjectGscConnectionRecord> {
                self.$field
                    .upsert_project_gsc_connection(
                        project_id,
                        google_email,
                        site_url,
                        brand_terms,
                        encrypted_refresh_token,
                        encrypted_access_token,
                        token_expires_at_ms,
                    )
                    .await
            }
            async fn update_project_gsc_config(
                &self,
                project_id: uuid::Uuid,
                site_url: Option<&str>,
                brand_terms: &str,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::ProjectGscConnectionRecord>> {
                self.$field
                    .update_project_gsc_config(project_id, site_url, brand_terms)
                    .await
            }
            async fn delete_project_gsc_connection(
                &self,
                project_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.delete_project_gsc_connection(project_id).await
            }
            async fn count_users(&self) -> trackdock_core::TrackdockResult<u64> {
                self.$field.count_users().await
            }
            async fn register_user(
                &self,
                email: &str,
                name: &str,
                password_hash: &str,
                invite: Option<&trackdock_core::OrgInviteRecord>,
                allow: bool,
                org_name: Option<&str>,
            ) -> trackdock_core::TrackdockResult<(trackdock_core::UserRecord, bool)> {
                self.$field
                    .register_user(email, name, password_hash, invite, allow, org_name)
                    .await
            }
            async fn accept_invite(
                &self,
                inv: &trackdock_core::OrgInviteRecord,
                user: &trackdock_core::UserRecord,
            ) -> trackdock_core::TrackdockResult<trackdock_core::OrgRole> {
                self.$field.accept_invite(inv, user).await
            }
            async fn upgrade_password(
                &self,
                id: uuid::Uuid,
                old: &str,
                new: &str,
            ) -> trackdock_core::TrackdockResult<()> {
                self.$field.upgrade_password(id, old, new).await
            }
            async fn create_user(
                &self,
                email: &str,
                name: &str,
                password_hash: &str,
            ) -> trackdock_core::TrackdockResult<trackdock_core::UserRecord> {
                self.$field.create_user(email, name, password_hash).await
            }
            async fn find_user_with_hash(
                &self,
                email: &str,
            ) -> trackdock_core::TrackdockResult<Option<(trackdock_core::UserRecord, String)>> {
                self.$field.find_user_with_hash(email).await
            }
            async fn get_user_with_hash(
                &self,
                user_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Option<(trackdock_core::UserRecord, String)>> {
                self.$field.get_user_with_hash(user_id).await
            }
            async fn get_user(
                &self,
                user_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::UserRecord>> {
                self.$field.get_user(user_id).await
            }
            async fn update_user_name(
                &self,
                user_id: uuid::Uuid,
                name: &str,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::UserRecord>> {
                self.$field.update_user_name(user_id, name).await
            }
            async fn set_user_password(
                &self,
                user_id: uuid::Uuid,
                new_password_hash: &str,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.set_user_password(user_id, new_password_hash).await
            }
            async fn list_user_oauth_accounts(
                &self,
                user_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::UserOAuthAccountRecord>> {
                self.$field.list_user_oauth_accounts(user_id).await
            }
            async fn find_user_by_oauth_identity(
                &self,
                provider: &str,
                provider_user_id: &str,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::UserRecord>> {
                self.$field
                    .find_user_by_oauth_identity(provider, provider_user_id)
                    .await
            }
            async fn link_user_oauth_account(
                &self,
                user_id: uuid::Uuid,
                provider: &str,
                provider_user_id: &str,
                provider_email: Option<&str>,
                provider_username: Option<&str>,
            ) -> trackdock_core::TrackdockResult<trackdock_core::LinkOAuthResult> {
                self.$field
                    .link_user_oauth_account(
                        user_id,
                        provider,
                        provider_user_id,
                        provider_email,
                        provider_username,
                    )
                    .await
            }
            async fn unlink_user_oauth_account(
                &self,
                user_id: uuid::Uuid,
                provider: &str,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.unlink_user_oauth_account(user_id, provider).await
            }
            async fn list_all_orgs(
                &self,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::OrganizationRecord>> {
                self.$field.list_all_orgs().await
            }
            async fn list_user_orgs(
                &self,
                user_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::OrgMembershipSummary>> {
                self.$field.list_user_orgs(user_id).await
            }
            async fn get_org(
                &self,
                org_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::OrganizationRecord>> {
                self.$field.get_org(org_id).await
            }
            async fn create_org(
                &self,
                name: &str,
                owner_user_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<(
                trackdock_core::OrganizationRecord,
                trackdock_core::ProjectRecord,
                trackdock_core::CreatedClient,
            )> {
                self.$field.create_org(name, owner_user_id).await
            }
            async fn update_org(
                &self,
                org_id: uuid::Uuid,
                name: &str,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::OrganizationRecord>> {
                self.$field.update_org(org_id, name).await
            }
            async fn delete_org(
                &self,
                org_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.delete_org(org_id).await
            }
            async fn get_member_role(
                &self,
                org_id: uuid::Uuid,
                user_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::OrgRole>> {
                self.$field.get_member_role(org_id, user_id).await
            }
            async fn list_org_members(
                &self,
                org_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::OrgMemberRecord>> {
                self.$field.list_org_members(org_id).await
            }
            async fn upsert_org_member(
                &self,
                org_id: uuid::Uuid,
                user_id: uuid::Uuid,
                role: trackdock_core::OrgRole,
            ) -> trackdock_core::TrackdockResult<()> {
                self.$field.upsert_org_member(org_id, user_id, role).await
            }
            async fn remove_org_member(
                &self,
                org_id: uuid::Uuid,
                user_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.remove_org_member(org_id, user_id).await
            }
            async fn count_org_owners(
                &self,
                org_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<u64> {
                self.$field.count_org_owners(org_id).await
            }
            async fn list_org_invites(
                &self,
                org_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::OrgInviteRecord>> {
                self.$field.list_org_invites(org_id).await
            }
            async fn create_org_invite(
                &self,
                org_id: uuid::Uuid,
                email: &str,
                role: trackdock_core::OrgRole,
                invited_by: Option<uuid::Uuid>,
                expires_at_ms: i64,
            ) -> trackdock_core::TrackdockResult<trackdock_core::OrgInviteRecord> {
                self.$field
                    .create_org_invite(org_id, email, role, invited_by, expires_at_ms)
                    .await
            }
            async fn resolve_org_invite(
                &self,
                token: &str,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::OrgInviteRecord>> {
                self.$field.resolve_org_invite(token).await
            }
            async fn mark_org_invite_accepted(
                &self,
                invite_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.mark_org_invite_accepted(invite_id).await
            }
            async fn delete_org_invite(
                &self,
                org_id: uuid::Uuid,
                invite_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.delete_org_invite(org_id, invite_id).await
            }
            async fn list_admin_org_summaries(
                &self,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::AdminOrgSummary>> {
                self.$field.list_admin_org_summaries().await
            }
            async fn list_admin_user_summaries(
                &self,
            ) -> trackdock_core::TrackdockResult<Vec<trackdock_core::AdminUserSummary>> {
                self.$field.list_admin_user_summaries().await
            }
            async fn admin_update_org(
                &self,
                org_id: uuid::Uuid,
                patch: &trackdock_core::AdminOrgUpdate,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::OrganizationRecord>> {
                self.$field.admin_update_org(org_id, patch).await
            }
            async fn admin_update_user(
                &self,
                user_id: uuid::Uuid,
                actor_id: uuid::Uuid,
                patch: &trackdock_core::AdminUserUpdate,
            ) -> trackdock_core::TrackdockResult<Option<trackdock_core::UserRecord>> {
                self.$field.admin_update_user(user_id, actor_id, patch).await
            }
            async fn admin_delete_user(
                &self,
                user_id: uuid::Uuid,
                actor_id: uuid::Uuid,
            ) -> trackdock_core::TrackdockResult<bool> {
                self.$field.admin_delete_user(user_id, actor_id).await
            }
            async fn get_instance_settings(
                &self,
                default_allow_registration: bool,
                default_allow_invitation: bool,
            ) -> trackdock_core::TrackdockResult<trackdock_core::InstanceSettings> {
                self.$field
                    .get_instance_settings(default_allow_registration, default_allow_invitation)
                    .await
            }
            async fn update_instance_settings(
                &self,
                allow_registration: Option<bool>,
                allow_invitation: Option<bool>,
                default_allow_registration: bool,
                default_allow_invitation: bool,
            ) -> trackdock_core::TrackdockResult<trackdock_core::InstanceSettings> {
                self.$field
                    .update_instance_settings(
                        allow_registration,
                        allow_invitation,
                        default_allow_registration,
                        default_allow_invitation,
                    )
                    .await
            }
            async fn export_metadata_snapshot(
                &self,
            ) -> trackdock_core::TrackdockResult<serde_json::Value> {
                self.$field.export_metadata_snapshot().await
            }
            async fn import_metadata_snapshot(
                &self,
                snapshot: &serde_json::Value,
            ) -> trackdock_core::TrackdockResult<usize> {
                self.$field.import_metadata_snapshot(snapshot).await
            }
        }
    };
}
