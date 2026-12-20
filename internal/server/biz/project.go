package biz

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/fx"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/contexts"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/apikey"
	"github.com/looplj/axonhub/internal/ent/privacy"
	"github.com/looplj/axonhub/internal/ent/project"
	"github.com/looplj/axonhub/internal/ent/role"
	"github.com/looplj/axonhub/internal/ent/userproject"
	"github.com/looplj/axonhub/internal/log"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/pkg/xcache"
	"github.com/looplj/axonhub/internal/pkg/xerrors"
	"github.com/looplj/axonhub/internal/scopes"
)

const negativeCacheTTL = 5 * time.Second

type ProjectServiceParams struct {
	fx.In

	CacheConfig xcache.Config
	Ent         *ent.Client
}

type ProjectService struct {
	*AbstractService

	ProjectCache        xcache.Cache[xcache.Entry[ent.Project]]
	permissionValidator *PermissionValidator

	staleMu   sync.RWMutex
	stale     map[string]xcache.Entry[ent.Project]
	refreshSF singleflight.Group

	startOnce         sync.Once
	reconcileStopOnce sync.Once
	reconcileStopCh   chan struct{}
	warmed            atomic.Bool
}

// projectReconcileInterval bounds how long a node's project cache can stay
// stale when no invalidation event reaches it. Freshness relies on events and
// this periodic comparison, not on a short memory TTL.
const projectReconcileInterval = 60 * time.Second

// Start warms the project cache and then reconciles it with the database on a
// fixed interval. Projects are read on every API-key-authenticated request, so
// a cold chain miss (remote Redis read plus DB query) would otherwise land on
// the first request after a restart.
func (s *ProjectService) Start() {
	s.startOnce.Do(func() {
		if s.db == nil || s.reconcileStopCh != nil {
			return
		}

		s.reconcileStopCh = make(chan struct{})
		ctx := context.Background()

		s.reconcile(ctx)
		s.warmed.Store(true)

		go func() {
			run := func() {
				defer func() {
					if rec := recover(); rec != nil {
						log.Error(ctx, "project cache reconcile panicked", log.Any("panic", rec))
					}
				}()

				s.reconcile(ctx)
			}

			ticker := time.NewTicker(projectReconcileInterval)
			defer ticker.Stop()

			for {
				select {
				case <-s.reconcileStopCh:
					return
				case <-ticker.C:
					run()
				}
			}
		}()
	})
}

// Stop halts the reconcile loop. Safe to call more than once.
func (s *ProjectService) Stop() {
	s.reconcileStopOnce.Do(func() {
		if s.reconcileStopCh != nil {
			close(s.reconcileStopCh)
		}
	})
}

// reconcile refreshes project cache entries whose database row changed.
// Unchanged projects are skipped, so the steady-state cost is one query per
// interval and no cache writes.
func (s *ProjectService) reconcile(ctx context.Context) {
	if s.entFromContext(ctx) == nil {
		return
	}

	projects, err := authz.RunAsHost(ctx, s.entFromContext(ctx), "project-cache-reconcile", func(hostCtx context.Context) ([]*ent.Project, error) {
		return ent.FromContext(hostCtx).Project.Query().Limit(10000).All(hostCtx)
	})
	if err != nil {
		log.Warn(ctx, "project cache reconcile: query failed", log.Cause(err))
		return
	}

	refreshed := 0

	for _, proj := range projects {
		key := buildProjectCacheKey(proj.ID)

		if entry, err := s.ProjectCache.Get(ctx, key); err == nil && !entry.IsExpired() && !entry.IsEmpty &&
			entry.Value.UpdatedAt.Equal(proj.UpdatedAt) {
			s.rememberProjectEntry(key, entry)

			continue
		}

		cached := xcache.NewEntry(*proj, 0)
		if err := s.ProjectCache.Set(ctx, key, *cached); err != nil {
			log.Warn(ctx, "project cache reconcile: cache set failed",
				log.Int("project_id", proj.ID), log.Cause(err))

			continue
		}

		s.rememberProjectEntry(key, *cached)
		refreshed++
	}

	log.Info(ctx, "project cache reconciled",
		log.Int("projects", len(projects)),
		log.Int("refreshed", refreshed))
}

func NewProjectService(params ProjectServiceParams) *ProjectService {
	return &ProjectService{
		AbstractService: &AbstractService{
			db: params.Ent,
		},
		ProjectCache:        xcache.NewFromConfig[xcache.Entry[ent.Project]](params.CacheConfig),
		permissionValidator: NewPermissionValidator(),
	}
}

// CreateProject creates a new project with owner role and assigns the creator as owner.
// It also creates three default project-level roles: admin, developer, and viewer.
func (s *ProjectService) CreateProject(ctx context.Context, input ent.CreateProjectInput) (*ent.Project, error) {
	currentUser, ok := contexts.GetUser(ctx)
	if !ok || currentUser == nil {
		return nil, fmt.Errorf("user not found in context")
	}

	client := s.entFromContext(ctx)

	// Check for duplicate project name
	exists, err := client.Project.Query().
		Where(project.NameEQ(input.Name)).
		Exist(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to check project name uniqueness: %w", err)
	}

	if exists {
		return nil, xerrors.DuplicateNameError("project", input.Name)
	}

	// Create the project
	createProject := client.Project.Create().
		SetName(input.Name)

	if input.Description != nil {
		createProject.SetDescription(*input.Description)
	}

	proj, err := createProject.Save(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create project: %w", err)
	}

	// Create project-level role presets. System infrastructure remains system-scoped.
	// Project Admin role - full project management permissions.
	adminScopes := []string{
		string(scopes.ScopeReadUsers),
		string(scopes.ScopeWriteUsers),
		string(scopes.ScopeReadRoles),
		string(scopes.ScopeWriteRoles),
		string(scopes.ScopeReadAPIKeys),
		string(scopes.ScopeWriteAPIKeys),
		string(scopes.ScopeReadRequests),
		string(scopes.ScopeWriteRequests),
		string(scopes.ScopeReadPrompts),
		string(scopes.ScopeWritePrompts),
	}

	_, err = client.Role.Create().
		SetName("Admin").
		SetLevel(role.LevelProject).
		SetProjectID(proj.ID).
		SetScopes(adminScopes).
		Save(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create admin role: %w", err)
	}

	// Developer role - use the project without gaining global Channel access.
	developerScopes := []string{
		string(scopes.ScopeReadAPIKeys),
		string(scopes.ScopeWriteAPIKeys),
		string(scopes.ScopeReadRequests),
		string(scopes.ScopeWriteRequests),
	}

	_, err = client.Role.Create().
		SetName("Developer").
		SetLevel(role.LevelProject).
		SetProjectID(proj.ID).
		SetScopes(developerScopes).
		Save(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create developer role: %w", err)
	}

	// Viewer role - inspect project content without changing it.
	viewerScopes := []string{
		string(scopes.ScopeReadPrompts),
		string(scopes.ScopeReadRequests),
	}

	_, err = client.Role.Create().
		SetName("Viewer").
		SetLevel(role.LevelProject).
		SetProjectID(proj.ID).
		SetScopes(viewerScopes).
		Save(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create viewer role: %w", err)
	}

	// Assign the creator as project owner
	_, err = client.UserProject.Create().
		SetUserID(currentUser.ID).
		SetProjectID(proj.ID).
		SetIsOwner(true).
		SetScopes([]string{}).
		Save(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to assign user to project: %w", err)
	}

	s.cacheProject(ctx, proj)

	return proj, nil
}

// UpdateProject updates an existing project.
func (s *ProjectService) UpdateProject(ctx context.Context, id int, input ent.UpdateProjectInput) (*ent.Project, error) {
	if input.ClearUsers || len(input.AddUserIDs) > 0 || len(input.RemoveUserIDs) > 0 {
		return nil, privacy.Denyf("use project membership operations to change project members")
	}
	client := s.entFromContext(ctx)

	mut := client.Project.UpdateOneID(id)
	mut.SetNillableName(input.Name)
	mut.SetNillableDescription(input.Description)

	project, err := mut.Save(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to update project: %w", err)
	}

	s.cacheProject(ctx, project)

	return project, nil
}

func (s *ProjectService) GetProjectByID(ctx context.Context, id int) (*ent.Project, error) {
	cacheKey := buildProjectCacheKey(id)

	// Try to get from cache. An entry whose freshness marker elapsed is
	// stale-while-revalidate: return the last known value and refresh it in
	// the background rather than making the request wait for the database.
	if entry, err := s.ProjectCache.Get(ctx, cacheKey); err == nil {
		s.rememberProjectEntry(cacheKey, entry)
		if entry.IsExpired() {
			s.refreshProjectAsync(ctx, id, cacheKey)
		}

		if entry.IsEmpty {
			return nil, fmt.Errorf("failed to get project: %w (id: %d)", ErrProjectNotFound, id)
		}

		// Guard against stale cache entries from older versions
		// (e.g., cache stored bare ent.Project instead of xcache.Entry[ent.Project]).
		if entry.Value.ID != 0 {
			return &entry.Value, nil
		}
	}

	if entry, ok := s.staleProjectEntry(cacheKey); ok {
		s.refreshProjectAsync(ctx, id, cacheKey)

		if entry.IsEmpty {
			return nil, fmt.Errorf("failed to get project: %w (id: %d)", ErrProjectNotFound, id)
		}
		if entry.Value.ID != 0 {
			return &entry.Value, nil
		}
	}

	// A started service has a warmed cache. A cold miss must not wait for the
	// remote database: trigger an async fill and report a local miss. Callers
	// retry/observe the project once the background refresh lands.
	if s.warmed.Load() && s.ProjectCache.GetType() != "noop" {
		s.refreshProjectAsync(ctx, id, cacheKey)
		return nil, fmt.Errorf("failed to get project: %w (id: %d)", ErrProjectNotFound, id)
	}

	client := s.entFromContext(ctx)
	if client == nil {
		return nil, fmt.Errorf("ent client not found in context")
	}

	proj, err := client.Project.Get(ctx, id)
	if err != nil {
		// Cache negative result to prevent cache penetration
		if ent.IsNotFound(err) {
			emptyEntry := xcache.NewEmptyEntry[ent.Project](negativeCacheTTL)
			_ = s.ProjectCache.Set(ctx, cacheKey, *emptyEntry)
			s.rememberProjectEntry(cacheKey, *emptyEntry)

			return nil, fmt.Errorf("failed to get project: %w (id: %d)", ErrProjectNotFound, id)
		}
		return nil, fmt.Errorf("failed to get project: %w", err)
	}

	// Cache positive result
	entry := xcache.NewEntry(*proj, 0) // Use default TTL

	err = s.ProjectCache.Set(ctx, cacheKey, *entry)
	if err != nil {
		log.Warn(ctx, "failed to cache project", zap.Error(err))
	} else {
		s.rememberProjectEntry(cacheKey, *entry)
	}

	return proj, nil
}

// cacheProject stores a project entity already returned by a local mutation,
// avoiding a cold database lookup on the next request.
func (s *ProjectService) cacheProject(ctx context.Context, proj *ent.Project) {
	if proj == nil {
		return
	}
	cacheKey := buildProjectCacheKey(proj.ID)
	entry := xcache.NewEntry(*proj, 0)
	if err := s.ProjectCache.Set(ctx, cacheKey, *entry); err != nil {
		log.Warn(ctx, "failed to cache project", zap.Error(err))
		return
	}
	s.rememberProjectEntry(cacheKey, *entry)
}

func (s *ProjectService) staleProjectEntry(cacheKey string) (xcache.Entry[ent.Project], bool) {
	if s.ProjectCache.GetType() == "noop" {
		return xcache.Entry[ent.Project]{}, false
	}

	s.staleMu.RLock()
	defer s.staleMu.RUnlock()

	entry, ok := s.stale[cacheKey]

	return entry, ok
}

func (s *ProjectService) rememberProjectEntry(cacheKey string, entry xcache.Entry[ent.Project]) {
	if s.ProjectCache.GetType() == "noop" {
		return
	}

	s.staleMu.Lock()
	if s.stale == nil {
		s.stale = make(map[string]xcache.Entry[ent.Project])
	}
	s.stale[cacheKey] = entry
	s.staleMu.Unlock()
}

func (s *ProjectService) forgetProjectEntry(cacheKey string) {
	s.staleMu.Lock()
	delete(s.stale, cacheKey)
	s.staleMu.Unlock()
}

// refreshProjectAsync reloads one project off the request path. Concurrent
// stale reads share a refresh, and the context keeps the request's ent client
// and authorization values while dropping its cancellation.
func (s *ProjectService) refreshProjectAsync(ctx context.Context, id int, cacheKey string) {
	s.refreshSF.DoChan(cacheKey, func() (any, error) {
		refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		client := s.entFromContext(refreshCtx)
		if client == nil {
			return nil, nil
		}

		proj, err := client.Project.Get(refreshCtx, id)
		if err != nil {
			if ent.IsNotFound(err) {
				emptyEntry := xcache.NewEmptyEntry[ent.Project](negativeCacheTTL)
				_ = s.ProjectCache.Set(refreshCtx, cacheKey, *emptyEntry)
				s.rememberProjectEntry(cacheKey, *emptyEntry)
			} else {
				log.Warn(refreshCtx, "project cache background refresh failed",
					log.Int("project_id", id), log.Cause(err))
			}

			return nil, nil
		}

		entry := xcache.NewEntry(*proj, 0)
		if err := s.ProjectCache.Set(refreshCtx, cacheKey, *entry); err != nil {
			log.Warn(refreshCtx, "project cache background set failed",
				log.Int("project_id", id), log.Cause(err))

			return nil, nil
		}

		s.rememberProjectEntry(cacheKey, *entry)

		return nil, nil
	})
}

// UpdateProjectProfiles updates the profiles of a project.
func (s *ProjectService) UpdateProjectProfiles(ctx context.Context, id int, profiles objects.ProjectProfiles) (*ent.Project, error) {
	// Validate profiles
	if err := ValidateProjectProfiles(profiles); err != nil {
		return nil, err
	}

	client := s.entFromContext(ctx)

	proj, err := client.Project.UpdateOneID(id).
		SetProfiles(&profiles).
		Save(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to update project profiles: %w", err)
	}

	s.cacheProject(ctx, proj)

	return proj, nil
}

// ValidateProjectProfiles validates that profile names are unique and the active profile exists.
func ValidateProjectProfiles(profiles objects.ProjectProfiles) error {
	// Validate that profile names are unique (case-insensitive)
	seen := make(map[string]bool)

	for _, profile := range profiles.Profiles {
		nameLower := strings.ToLower(strings.TrimSpace(profile.Name))
		if nameLower == "" {
			return fmt.Errorf("profile name cannot be empty")
		}

		if seen[nameLower] {
			return fmt.Errorf("duplicate profile name: %s", profile.Name)
		}

		seen[nameLower] = true

		if !profile.ChannelTagsMatchMode.IsValid() {
			return fmt.Errorf("profile '%s' channelTagsMatchMode is invalid", profile.Name)
		}
	}

	// Validate that active profile exists in the profiles list (if set)
	if profiles.ActiveProfile != "" {
		found := false

		for _, profile := range profiles.Profiles {
			if profile.Name == profiles.ActiveProfile {
				found = true

				break
			}
		}

		if !found {
			return fmt.Errorf("active profile '%s' does not exist in the profiles list", profiles.ActiveProfile)
		}
	}

	return nil
}

// UpdateProjectStatus updates the status of a project.
func (s *ProjectService) UpdateProjectStatus(ctx context.Context, id int, status project.Status) (*ent.Project, error) {
	client := s.entFromContext(ctx)

	proj, err := client.Project.UpdateOneID(id).
		SetStatus(status).
		Save(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to update project status: %w", err)
	}

	s.cacheProject(ctx, proj)

	return proj, nil
}

func buildProjectCacheKey(id int) string {
	return fmt.Sprintf("project:%d", id)
}

// invalidateProjectCache removes a project from cache.
func (s *ProjectService) invalidateProjectCache(ctx context.Context, id int) {
	cacheKey := buildProjectCacheKey(id)
	s.forgetProjectEntry(cacheKey)
	_ = s.ProjectCache.Delete(ctx, cacheKey)
}

// DeleteProject soft deletes a project and handles all related data.
// This method performs the following operations:
// 1. Validates permissions
// 2. Deletes UserProject relationships
// 3. Deletes project-level roles
// 4. Deletes project API keys
// 5. Soft deletes the project
// 6. Invalidates project cache.
func (s *ProjectService) DeleteProject(ctx context.Context, id int) error {
	// Validate permissions before deleting
	if err := s.permissionValidator.CanDeleteProject(ctx, id); err != nil {
		return fmt.Errorf("permission denied: %w", err)
	}

	return s.RunInTransaction(ctx, func(ctx context.Context) error {
		client := s.entFromContext(ctx)

		// Get project to verify it exists
		proj, err := client.Project.Get(ctx, id)
		if err != nil {
			return fmt.Errorf("failed to get project: %w", err)
		}

		// 1. Delete UserProject relationships
		_, err = client.UserProject.Delete().
			Where(userproject.ProjectIDEQ(id)).
			Exec(ctx)
		if err != nil {
			return fmt.Errorf("failed to delete project users: %w", err)
		}

		// 2. Delete project-level roles
		_, err = client.Role.Delete().
			Where(role.ProjectIDEQ(proj.ID)).
			Exec(ctx)
		if err != nil {
			return fmt.Errorf("failed to delete project roles: %w", err)
		}

		// 3. Delete project API keys
		_, err = client.APIKey.Delete().
			Where(apikey.ProjectIDEQ(proj.ID)).
			Exec(ctx)
		if err != nil {
			return fmt.Errorf("failed to delete project API keys: %w", err)
		}

		// 4. Soft delete the project
		err = client.Project.DeleteOneID(id).Exec(ctx)
		if err != nil {
			return fmt.Errorf("failed to delete project: %w", err)
		}

		// 5. Invalidate project cache
		s.invalidateProjectCache(ctx, id)

		return nil
	})
}
