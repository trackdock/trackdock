import { TimezoneSelect } from '@/components/TimezoneSelect';
import { browserTimezone } from '@/lib/timezone';
import { useState } from 'react';
import { Building2, FolderPlus, Globe, Server, Smartphone, UserPlus } from 'lucide-react';
import {
  Alert,
  AlertContent,
  AlertDescription,
  AlertIcon,
  AlertTitle,
} from '@/components/motion/alert';
import { toast } from '@/components/motion/animated-toast-stack';
import { Button } from '@/components/motion/button/base';
import {
  CenterMorphModal,
  CenterMorphModalClose,
  CenterMorphModalContent,
} from '@/components/motion/center-morph-modal';
import { CopyButton } from '@/components/motion/copy-button';
import { Input } from '@/components/motion/input';
import { BeSelect } from '@/components/openpanel-layout';
import {
  trackdockApi,
  type OrgInviteDto,
  type OrgRole,
  type ProjectType,
} from '@/lib/api';
import { useT } from '@/lib/app-i18n';

interface CreateProjectModalProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  orgId: string;
  orgName: string;
  onCreated: (projectSlug: string) => Promise<void>;
}

export function CreateProjectModal({
  open,
  onOpenChange,
  orgId,
  orgName,
  onCreated,
}: CreateProjectModalProps) {
  const t = useT();
  const [projectType, setProjectType] = useState<ProjectType>('web');
  const [name, setName] = useState('');
  const [timezone, setTimezone] = useState(browserTimezone);
  const [domain, setDomain] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  const reset = () => {
    setProjectType('web');
    setName('');
    setDomain('');
    setTimezone(browserTimezone());
    setError('');
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!name.trim()) return;
    setSubmitting(true);
    setError('');
    try {
      const res = await trackdockApi.createProject(
        name.trim(),
        domain.trim(),
        orgId || undefined,
        projectType,
        timezone,
      );
      const createdName = res.project.name;
      reset();
      onOpenChange(false);
      toast.success(`Project "${createdName}" created`);
      await onCreated(res.project.slug);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to create project');
    } finally {
      setSubmitting(false);
    }
  };

  const typeOptions: Array<{
    value: ProjectType;
    label: string;
    desc: string;
    icon: typeof Globe;
  }> = [
    { value: 'web', label: t('projectType.web'), desc: t('projectType.webDesc'), icon: Globe },
    { value: 'app', label: t('projectType.app'), desc: t('projectType.appDesc'), icon: Smartphone },
    {
      value: 'backend',
      label: t('projectType.backend'),
      desc: t('projectType.backendDesc'),
      icon: Server,
    },
  ];

  const domainFieldLabel =
    projectType === 'app'
      ? t('projectType.appIdLabel')
      : projectType === 'backend'
        ? t('projectType.serviceHostLabel')
        : t('modal.createProject.domainLabel');
  const domainPlaceholder =
    projectType === 'app'
      ? 'com.example.app'
      : projectType === 'backend'
        ? 'api.example.com'
        : 'app.example.com';
  const DomainIcon = projectType === 'app' ? Smartphone : projectType === 'backend' ? Server : Globe;

  return (
    <CenterMorphModal
      open={open}
      onOpenChange={(next) => {
        if (!next) reset();
        onOpenChange(next);
      }}
    >
      <CenterMorphModalContent
        ariaLabel="Create new project"
        className="w-full max-w-md rounded-xl border border-border bg-card p-5 text-card-foreground shadow-xl"
      >
        <div className="space-y-4">
          <div className="flex items-start gap-3 pr-6">
            <div className="flex size-9 shrink-0 items-center justify-center rounded-lg border border-border bg-muted/50 text-foreground">
              <FolderPlus className="size-4" />
            </div>
            <div>
              <h2 className="text-sm font-semibold tracking-tight">{t('modal.createProject.title')}</h2>
              <p className="mt-0.5 text-xs text-muted-foreground">
                {t('modal.createProject.desc', { orgName })}
              </p>
            </div>
          </div>

          {error && (
            <Alert variant="destructive">
              <AlertIcon />
              <AlertContent>
                <AlertTitle className="text-xs">{t('modal.createProject.errorTitle')}</AlertTitle>
                <AlertDescription className="text-xs">{error}</AlertDescription>
              </AlertContent>
            </Alert>
          )}

          <form onSubmit={handleSubmit} className="space-y-3 text-xs">
            <div>
              <label className="mb-1.5 block font-medium text-muted-foreground">
                {t('projectType.label')}
              </label>
              <div className="grid grid-cols-3 gap-2">
                {typeOptions.map((opt) => {
                  const Icon = opt.icon;
                  const active = projectType === opt.value;
                  return (
                    <button
                      key={opt.value}
                      type="button"
                      onClick={() => setProjectType(opt.value)}
                      className={`flex cursor-pointer flex-col items-start gap-1 rounded-lg border p-2.5 text-left transition-colors ${
                        active
                          ? 'border-blue-500/70 bg-blue-500/10 text-foreground'
                          : 'border-border/80 bg-muted/20 text-muted-foreground hover:border-border hover:text-foreground'
                      }`}
                    >
                      <Icon className={`size-4 ${active ? 'text-blue-400' : 'text-muted-foreground'}`} />
                      <span className="text-xs font-semibold leading-tight text-foreground">
                        {opt.label}
                      </span>
                      <span className="line-clamp-2 text-[10px] leading-snug text-muted-foreground">
                        {opt.desc}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>

            <div>
              <label className="mb-1 block font-medium text-muted-foreground">{t('modal.createProject.nameLabel')}</label>
              <Input
                value={name}
                onChange={setName}
                placeholder={
                  projectType === 'app'
                    ? 'iOS & Android App'
                    : projectType === 'backend'
                      ? 'Billing & Auth API'
                      : t('modal.createProject.namePlaceholder')
                }
              />
            </div>

            <div>
              <label className="mb-1 block font-medium text-muted-foreground">
                {domainFieldLabel} <span className="opacity-60">({t('common.optional')})</span>
              </label>
              <Input
                value={domain}
                onChange={setDomain}
                leftIcon={<DomainIcon className="size-3.5" />}
                placeholder={domainPlaceholder}
              />
            </div>

            <TimezoneSelect value={timezone} onChange={setTimezone} disabled={submitting} />

            <div className="flex items-center justify-end gap-2 pt-2">
              <CenterMorphModalClose>
                <Button type="button" size="sm" variant="ghost">
                  {t('common.cancel')}
                </Button>
              </CenterMorphModalClose>
              <Button
                type="submit"
                size="sm"
                variant="primary"
                disabled={submitting || !name.trim()}
              >
                {submitting ? t('common.creating') : t('modal.createProject.submit')}
              </Button>
            </div>
          </form>
        </div>
      </CenterMorphModalContent>
    </CenterMorphModal>
  );
}

interface CreateOrgModalProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  authenticated: boolean;
  onRequireAuth: () => void;
  onCreated: (orgSlug: string, defaultProjectSlug: string) => Promise<void>;
}

export function CreateOrgModal({
  open,
  onOpenChange,
  authenticated,
  onRequireAuth,
  onCreated,
}: CreateOrgModalProps) {
  const t = useT();
  const [name, setName] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  const reset = () => {
    setName('');
    setError('');
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!name.trim()) return;
    setSubmitting(true);
    setError('');
    try {
      const res = await trackdockApi.createOrg(name.trim());
      const createdName = res.org.name;
      reset();
      onOpenChange(false);
      toast.success(`Organization "${createdName}" created`);
      await onCreated(res.org.slug, res.default_project.slug);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to create organization');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <CenterMorphModal
      open={open}
      onOpenChange={(next) => {
        if (!next) reset();
        onOpenChange(next);
      }}
    >
      <CenterMorphModalContent
        ariaLabel="Create new organization"
        className="w-full max-w-md rounded-xl border border-border bg-card p-5 text-card-foreground shadow-xl"
      >
        <div className="space-y-4">
          <div className="flex items-start gap-3 pr-6">
            <div className="flex size-9 shrink-0 items-center justify-center rounded-lg border border-border bg-muted/50 text-foreground">
              <Building2 className="size-4" />
            </div>
            <div>
              <h2 className="text-sm font-semibold tracking-tight">{t('modal.createOrg.title')}</h2>
              <p className="mt-0.5 text-xs text-muted-foreground">
                {t('modal.createOrg.desc')}
              </p>
            </div>
          </div>

          {!authenticated ? (
            <div className="space-y-3">
              <Alert variant="info">
                <AlertIcon />
                <AlertContent>
                  <AlertTitle className="text-xs">{t('modal.createOrg.authTitle')}</AlertTitle>
                  <AlertDescription className="text-xs">
                    {t('modal.createOrg.authDesc')}
                  </AlertDescription>
                </AlertContent>
              </Alert>
              <div className="flex justify-end gap-2">
                <CenterMorphModalClose>
                  <Button type="button" size="sm" variant="ghost">
                    {t('common.cancel')}
                  </Button>
                </CenterMorphModalClose>
                <Button
                  type="button"
                  size="sm"
                  variant="primary"
                  onClick={() => {
                    onOpenChange(false);
                    onRequireAuth();
                  }}
                >
                  {t('common.signIn')}
                </Button>
              </div>
            </div>
          ) : (
            <>
              {error && (
                <Alert variant="destructive">
                  <AlertIcon />
                  <AlertContent>
                    <AlertTitle className="text-xs">{t('modal.createOrg.errorTitle')}</AlertTitle>
                    <AlertDescription className="text-xs">{error}</AlertDescription>
                  </AlertContent>
                </Alert>
              )}

              <form onSubmit={handleSubmit} className="space-y-3 text-xs">
                <div>
                  <label className="mb-1 block font-medium text-muted-foreground">{t('modal.createOrg.nameLabel')}</label>
                  <Input
                    value={name}
                    onChange={setName}
                    leftIcon={<Building2 className="size-3.5" />}
                    placeholder={t('modal.createOrg.namePlaceholder')}
                  />
                </div>

                <div className="flex items-center justify-end gap-2 pt-2">
                  <CenterMorphModalClose>
                    <Button type="button" size="sm" variant="ghost">
                      {t('common.cancel')}
                    </Button>
                  </CenterMorphModalClose>
                  <Button
                    type="submit"
                    size="sm"
                    variant="primary"
                    disabled={submitting || !name.trim()}
                  >
                    {submitting ? t('common.creating') : t('modal.createOrg.submit')}
                  </Button>
                </div>
              </form>
            </>
          )}
        </div>
      </CenterMorphModalContent>
    </CenterMorphModal>
  );
}

interface InviteMemberModalProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  orgId: string;
  orgName: string;
  isOwner: boolean;
  authenticated: boolean;
  onRequireAuth: () => void;
  onInvited: () => Promise<void>;
}

export function InviteMemberModal({
  open,
  onOpenChange,
  orgId,
  orgName,
  isOwner,
  authenticated,
  onRequireAuth,
  onInvited,
}: InviteMemberModalProps) {
  const t = useT();
  const [email, setEmail] = useState('');
  const [role, setRole] = useState<OrgRole>('write');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');
  const [createdInvite, setCreatedInvite] = useState<OrgInviteDto | null>(null);

  const origin = typeof window !== 'undefined' ? window.location.origin : 'http://localhost:3000';

  const reset = () => {
    setEmail('');
    setRole('write');
    setError('');
    setCreatedInvite(null);
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!email.includes('@')) return;
    setSubmitting(true);
    setError('');
    setCreatedInvite(null);
    try {
      const inv = await trackdockApi.createOrgInvite(orgId, email.trim(), role);
      setCreatedInvite(inv);
      setEmail('');
      toast.success(`Invite link created for ${inv.email}`);
      await onInvited();
    } catch (err) {
      const message = err instanceof Error ? err.message : t('modal.invite.errorTitle');
      setError(message === 'invalid input: user is already a member of this organization'
        ? t('modal.invite.alreadyMember')
        : message);
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <CenterMorphModal
      open={open}
      onOpenChange={(next) => {
        if (!next) reset();
        onOpenChange(next);
      }}
    >
      <CenterMorphModalContent
        ariaLabel="Invite teammate"
        className="w-full max-w-md rounded-xl border border-border bg-card p-5 text-card-foreground shadow-xl"
      >
        <div className="space-y-4">
          <div className="flex items-start gap-3 pr-6">
            <div className="flex size-9 shrink-0 items-center justify-center rounded-lg border border-border bg-muted/50 text-foreground">
              <UserPlus className="size-4" />
            </div>
            <div>
              <h2 className="text-sm font-semibold tracking-tight">{t('modal.invite.title')}</h2>
              <p className="mt-0.5 text-xs text-muted-foreground">
                {t('modal.invite.desc', { orgName })}
              </p>
            </div>
          </div>

          {!authenticated ? (
            <div className="space-y-3">
              <Alert variant="info">
                <AlertIcon />
                <AlertContent>
                  <AlertTitle className="text-xs">{t('modal.invite.authTitle')}</AlertTitle>
                  <AlertDescription className="text-xs">
                    {t('modal.invite.authDesc')}
                  </AlertDescription>
                </AlertContent>
              </Alert>
              <div className="flex justify-end gap-2">
                <CenterMorphModalClose>
                  <Button type="button" size="sm" variant="ghost">
                    {t('common.cancel')}
                  </Button>
                </CenterMorphModalClose>
                <Button
                  type="button"
                  size="sm"
                  variant="primary"
                  onClick={() => {
                    onOpenChange(false);
                    onRequireAuth();
                  }}
                >
                  {t('common.enableAuth')}
                </Button>
              </div>
            </div>
          ) : (
            <>
              {error && (
                <Alert variant="destructive">
                  <AlertIcon />
                  <AlertContent>
                    <AlertTitle className="text-xs">{t('modal.invite.errorTitle')}</AlertTitle>
                    <AlertDescription className="text-xs">{error}</AlertDescription>
                  </AlertContent>
                </Alert>
              )}

              {createdInvite && (
                <Alert variant="info">
                  <AlertIcon />
                  <AlertContent>
                    <AlertTitle className="text-xs">
                      {t('modal.invite.ready', { email: createdInvite.email, role: createdInvite.role })}
                    </AlertTitle>
                    <AlertDescription className="mt-1 flex items-center gap-2">
                      <code className="flex-1 truncate rounded bg-background/80 px-2 py-1 font-mono text-[11px]">
                        {`${origin}/invite/${createdInvite.token}`}
                      </code>
                      <CopyButton value={`${origin}/invite/${createdInvite.token}`} />
                    </AlertDescription>
                  </AlertContent>
                </Alert>
              )}

              <form onSubmit={handleSubmit} className="space-y-3 text-xs">
                <div>
                  <label className="mb-1 block font-medium text-muted-foreground">{t('modal.invite.emailLabel')}</label>
                  <Input
                    value={email}
                    onChange={setEmail}
                    placeholder="teammate@company.test"
                  />
                </div>
                <div>
                  <label className="mb-1 block font-medium text-muted-foreground">{t('modal.invite.roleLabel')}</label>
                  <BeSelect
                    value={role}
                    onValueChange={(v) => setRole(v as OrgRole)}
                    className="w-full"
                    options={[
                      ...(isOwner ? [{ value: 'owner', label: 'owner' }] : []),
                      { value: 'admin', label: 'admin' },
                      { value: 'write', label: 'write' },
                      { value: 'read', label: 'read' },
                    ]}
                  />
                </div>
                <div className="flex items-center justify-end gap-2 pt-2">
                  <CenterMorphModalClose>
                    <Button type="button" size="sm" variant="ghost">
                      {t('common.done')}
                    </Button>
                  </CenterMorphModalClose>
                  <Button
                    type="submit"
                    size="sm"
                    variant="primary"
                    disabled={submitting || !email.includes('@')}
                  >
                    {submitting ? t('modal.invite.generating') : t('modal.invite.submit')}
                  </Button>
                </div>
              </form>
            </>
          )}
        </div>
      </CenterMorphModalContent>
    </CenterMorphModal>
  );
}
