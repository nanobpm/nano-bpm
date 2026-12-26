// The identity/authorization scenario registry for the differential harness
// (https://github.com/nanobpm/nano-bpm/issues/2707). See README.md.
//
// A scenario is a list of v2 REST steps. Steps with `compare: false` are setup
// (their `expect` status must hold on each backend, but their bodies are not
// compared); every other step's status and normalised body are compared between
// Nano and Camunda. `as` picks the actor (default `admin`); `${run}` is a
// per-run unique suffix and `save` binds response values for later steps.
//
// `pending` marks a scenario whose Nano side has not landed yet. It still runs
// against Camunda (so the scenario itself stays valid against the reference),
// but Nano is not compared until the listed issues land; then delete `pending`.
// `run.mjs --include-pending` reports which pending scenarios already match.

/** The areas https://github.com/nanobpm/nano-bpm/issues/2707 requires covered. */
export const COVERAGE = [
  'built-in-roles',
  'direct-grant',
  'grant-via-group',
  'grant-via-role',
  'grant-via-mapping-rule',
  'wildcard',
  'create-process-instance',
  'job-operations',
  'user-task-grant-by-property',
  'search-filtering',
  'authentication-me',
  'identity-crud-validation',
  'audit-log',
  'unauthenticated',
];

// Nano issues the pending scenarios wait on (the identity-parity plan, ADR 0071).
const ENTITIES = 2701; // identity entities + default roles
const ENDPOINTS = 2702; // identity REST endpoints + /v2/authentication/me
const ENFORCED = 2703; // Camunda authorization model enforced per command
const FILTERED = 2704; // search/get filtered by READ
const AUDIT = 2705; // user-operations audit log

export const PROCESS_ID = 'identity-parity-${run}';
/** A second process, so a search can show whether results leak across processes. */
export const OTHER_PROCESS_ID = 'identity-parity-other-${run}';

/** A service task then a user task, with DI (AGENTS.md: BPMN models need DI). */
export const bpmnFor = (processId) => `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI"
  xmlns:dc="http://www.omg.org/spec/DD/20100524/DC"
  xmlns:di="http://www.omg.org/spec/DD/20100524/DI"
  xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"
  id="Definitions_identity" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="${processId}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="work" name="Work">
      <bpmn:extensionElements><zeebe:taskDefinition type="identity-parity-\${run}" /></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:userTask id="review" name="Review">
      <bpmn:extensionElements><zeebe:userTask /><zeebe:assignmentDefinition assignee="alice-\${run}" candidateUsers="alice-\${run}" candidateGroups="g-\${run}" /></bpmn:extensionElements>
      <bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:userTask>
    <bpmn:endEvent id="end"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="work" />
    <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="review" />
    <bpmn:sequenceFlow id="f3" sourceRef="review" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d"><bpmndi:BPMNPlane id="p" bpmnElement="${processId}">
    <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="work_di" bpmnElement="work"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="review_di" bpmnElement="review"><dc:Bounds x="340" y="78" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="490" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="290" y="118" /><di:waypoint x="340" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="f3_di" bpmnElement="f3"><di:waypoint x="440" y="118" /><di:waypoint x="490" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>
`;
export const BPMN = bpmnFor(PROCESS_ID);

// ---- step helpers (setup steps are never compared) ----

const setup = (method, path, body, extra = {}) => ({ method, path, body, compare: false, expect: 201, ...extra });

/** Creates the scenario user `alice-${run}` (password `alice-pw-${run}`). */
const createAlice = setup('POST', '/v2/users', {
  username: 'alice-${run}',
  password: 'alice-pw-${run}',
  name: 'Alice',
  email: 'alice-${run}@example.com',
});

/** Creates `bob-${run}` (password `bob-pw-${run}`), a principal with no role. */
const createBob = setup('POST', '/v2/users', {
  username: 'bob-${run}',
  password: 'bob-pw-${run}',
  name: 'Bob',
  email: 'bob-${run}@example.com',
});

/** Activates at most one job of the scenario's job type. */
const activation = { type: 'identity-parity-${run}', timeout: 60000, maxJobsToActivate: 1, worker: 'parity' };

const grant = (ownerType, ownerId, resourceType, permissionTypes, resource = { resourceId: '*' }) =>
  setup('POST', '/v2/authorizations', { ownerType, ownerId, resourceType, permissionTypes, ...resource });

const deploy = { method: 'POST', path: '/v2/deployments', deploy: true, compare: false, expect: 200 };

const startInstance = setup('POST', '/v2/process-instances', { processDefinitionId: PROCESS_ID }, {
  expect: 200,
  save: { instanceKey: 'processInstanceKey' },
});

// The read model is eventually consistent on Camunda; wait for the condition.
const waitForUserTask = setup('POST', '/v2/user-tasks/search', { filter: { processInstanceKey: '${instanceKey}' } }, {
  expect: 200,
  until: { status: 200, minItems: 1 },
  save: { userTaskKey: 'items.0.userTaskKey' },
});

const completeServiceTask = [
  setup('POST', '/v2/jobs/activation', { type: 'identity-parity-${run}', timeout: 60000, maxJobsToActivate: 1, worker: 'parity' }, {
    expect: 200,
    save: { jobKey: 'jobs.0.jobKey' },
  }),
  setup('POST', '/v2/jobs/${jobKey}/completion', {}, { expect: 204 }),
];

// Setup writes reach the (eventually consistent) read model later; wait, as
// admin, until the written entity is visible before a compared read depends on
// it. Admin polls never mask an actor's authorization denial.
const visible = (path) => setup('GET', path, undefined, { expect: 200, until: { status: 200 } });
// Create-then-search: poll the exact search a compared step will run, as an
// authorized admin, until the created entity is indexed. A missed deadline is
// a "not indexed" setup failure, never a parity mismatch.
const indexed = (path, body = {}, minItems = 1) => setup('POST', path, body, { expect: 200, until: { status: 200, minItems }, indexed: true });

// A compared search page: its items and paging totals (a leaked count shows
// in totalItems even when items match), not the backend-specific cursors.
const PAGE = ['items', 'page.totalItems', 'page.hasMoreTotalItems'];

// Job activation enforces permissions by filtering: an allowed and a denied
// activation both return 200, so compare which job came back (its identity,
// not the backend-specific deadline), never the status alone.
const JOB = ['jobs.0.type', 'jobs.0.processInstanceKey', 'jobs.0.elementId'];

const pending = (issues, reason) => ({ issues, reason });

// Built-in roles carry grants that a role read (metadata only) never shows:
// assign each role to the caller and compare representative operations, so a
// missing or overly broad grant is a status mismatch.
const BUILT_IN_ROLE_PROBES = ['connectors', 'rpa', 'app-integrations', 'task-worker'].map((role) => ({
  name: `built-in-role-${role}-grants`,
  covers: 'built-in-roles',
  pending: pending([ENTITIES, ENDPOINTS, ENFORCED], `the ${role} role's default grants`),
  steps: [
    createAlice,
    deploy,
    startInstance,
    setup('PUT', `/v2/roles/${role}/users/alice-\${run}`, undefined, { expect: 204 }),
    indexed('/v2/process-definitions/search', { filter: { processDefinitionId: PROCESS_ID } }),
    { name: `${role}: activate jobs`, method: 'POST', path: '/v2/jobs/activation', as: 'alice', body: { type: 'identity-parity-${run}', timeout: 60000, maxJobsToActivate: 1, worker: 'parity' }, fields: JOB },
    { name: `${role}: start an instance`, method: 'POST', path: '/v2/process-instances', as: 'alice', body: { processDefinitionId: PROCESS_ID }, fields: [] },
    { name: `${role}: read a process definition`, method: 'POST', path: '/v2/process-definitions/search', as: 'alice', body: { filter: { processDefinitionId: PROCESS_ID } }, fields: PAGE },
    { name: `${role}: create a user`, method: 'POST', path: '/v2/users', as: 'alice', body: { username: 'bob-${run}', password: 'pw-${run}', name: 'Bob', email: 'bob-${run}@example.com' }, fields: [] },
    { name: `${role}: create an authorization`, method: 'POST', path: '/v2/authorizations', as: 'alice', body: { ownerType: 'USER', ownerId: 'alice-${run}', resourceType: 'USER', permissionTypes: ['READ'], resourceId: '*' }, fields: [] },
  ],
}));

// Every supported USER_TASK authorization path, each on its own task fixture
// (a successful completion consumes the task): denied before the grant,
// then read, assign, update, unassign and complete after it.
const taskOps = (label) => [
  { name: `${label}: read`, method: 'GET', path: '/v2/user-tasks/${userTaskKey}', as: 'alice', fields: ['elementId', 'state'] },
  { name: `${label}: assign`, method: 'POST', path: '/v2/user-tasks/${userTaskKey}/assignment', as: 'alice', body: { assignee: 'alice-${run}', allowOverride: true }, fields: [] },
  { name: `${label}: update`, method: 'PATCH', path: '/v2/user-tasks/${userTaskKey}', as: 'alice', body: { changeset: { priority: 60 } }, fields: [] },
  { name: `${label}: unassign`, method: 'DELETE', path: '/v2/user-tasks/${userTaskKey}/assignee', as: 'alice', fields: [] },
  { name: `${label}: complete`, method: 'POST', path: '/v2/user-tasks/${userTaskKey}/completion', as: 'alice', body: {}, fields: [] },
];
const USER_TASK_PATHS = [
  ['process-definition-update', [grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['READ_USER_TASK', 'UPDATE_USER_TASK'], { resourceId: PROCESS_ID })]],
  ['process-definition-complete', [grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['READ_USER_TASK', 'COMPLETE_USER_TASK'], { resourceId: PROCESS_ID })]],
  ['direct-task-update', [grant('USER', 'alice-${run}', 'USER_TASK', ['READ', 'UPDATE'])]],
  ['direct-task-complete', [grant('USER', 'alice-${run}', 'USER_TASK', ['READ', 'COMPLETE'])]],
  ['candidate-user-property', [grant('USER', 'alice-${run}', 'USER_TASK', ['READ', 'UPDATE', 'COMPLETE'], { resourcePropertyName: 'candidateUsers' })]],
  ['candidate-group-property', [
    setup('POST', '/v2/groups', { groupId: 'g-${run}', name: 'G' }),
    setup('PUT', '/v2/groups/g-${run}/users/alice-${run}', undefined, { expect: 204 }),
    grant('GROUP', 'g-${run}', 'USER_TASK', ['READ', 'UPDATE', 'COMPLETE'], { resourcePropertyName: 'candidateGroups' }),
  ]],
].map(([label, grants]) => ({
  name: `user-task-grant-${label}`,
  covers: 'user-task-grant-by-property',
  pending: pending([ENTITIES, ENDPOINTS, ENFORCED], `USER_TASK authorization via ${label}`),
  steps: [
    createAlice,
    deploy,
    startInstance,
    ...completeServiceTask,
    waitForUserTask,
    ...taskOps(`${label}, no grant`).filter((st) => !st.path.endsWith('/completion')),
    ...grants,
    ...taskOps(label),
  ],
}));

// Process-instance and process-definition searches as alice, granted READ on
// PROCESS_ID only: a search over the other process (alone, or together with
// the granted one) must not return its instances, definitions or counts.
const crossProcessSearches = (label) => {
  const out = [];
  const other = ['other process', { processDefinitionId: OTHER_PROCESS_ID }];
  // Both searches take an advanced (`$in`) string filter
  // (spec/process-definitions.yaml, spec/process-instances.yaml). `$in`
  // matches one instance/definition per process: wait for both, so a granted
  // one still being indexed cannot pass as filtered out, and the probe checks
  // that filtering keeps (and counts) the authorized result.
  const both = ['both processes', { processDefinitionId: { $in: [PROCESS_ID, OTHER_PROCESS_ID] } }, 2];
  for (const [what, path, scopes] of [['instances', '/v2/process-instances/search', [other, both]], ['definitions', '/v2/process-definitions/search', [other, both]]]) {
    for (const [scope, filter, minItems = 1] of scopes) {
      const body = { filter };
      out.push(indexed(path, body, minItems), { name: `${label}: ${what} of the ${scope}`, method: 'POST', path, as: 'alice', body, fields: PAGE });
    }
  }
  return out;
};

export const SCENARIOS = [
  {
    name: 'anonymous-request-is-rejected',
    covers: 'unauthenticated',
    steps: [{ name: 'GET /v2/topology without credentials', method: 'GET', path: '/v2/topology', as: 'anonymous', fields: [] }],
  },
  {
    name: 'built-in-roles-exist',
    covers: 'built-in-roles',
    pending: pending([ENTITIES, ENDPOINTS], 'Nano has no default roles or /v2/roles yet'),
    steps: [
      visible('/v2/roles/admin'),
      visible('/v2/roles/readonly-admin'),
      visible('/v2/roles/connectors'),
      visible('/v2/roles/rpa'),
      visible('/v2/roles/app-integrations'),
      visible('/v2/roles/task-worker'),
      { method: 'GET', path: '/v2/roles/admin' },
      { method: 'GET', path: '/v2/roles/readonly-admin' },
      { method: 'GET', path: '/v2/roles/connectors' },
      { method: 'GET', path: '/v2/roles/rpa' },
      { method: 'GET', path: '/v2/roles/app-integrations' },
      { method: 'GET', path: '/v2/roles/task-worker' },
    ],
  },
  {
    name: 'readonly-admin-reads-but-cannot-write',
    covers: 'built-in-roles',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'roles, membership and per-command checks'),
    steps: [
      createAlice,
      setup('PUT', '/v2/roles/readonly-admin/users/alice-${run}', undefined, { expect: 204 }),
      indexed('/v2/users/search', { filter: { username: 'alice-${run}' } }),
      { name: 'read users as readonly-admin', method: 'POST', path: '/v2/users/search', as: 'alice', body: { filter: { username: 'alice-${run}' } }, fields: PAGE },
      { name: 'create a user as readonly-admin', method: 'POST', path: '/v2/users', as: 'alice', body: { username: 'bob-${run}', password: 'pw-${run}', name: 'Bob', email: 'bob-${run}@example.com' } },
    ],
  },
  {
    name: 'no-grant-means-forbidden',
    covers: 'direct-grant',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'users via REST and per-command checks'),
    steps: [
      createAlice,
      { name: 'create a role without a grant', method: 'POST', path: '/v2/roles', as: 'alice', body: { roleId: 'r-${run}', name: 'R' } },
    ],
  },
  {
    name: 'direct-user-grant-allows',
    covers: 'direct-grant',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'users and authorizations via REST'),
    steps: [
      createAlice,
      grant('USER', 'alice-${run}', 'ROLE', ['CREATE']),
      { name: 'create a role with a direct grant', method: 'POST', path: '/v2/roles', as: 'alice', body: { roleId: 'r-${run}', name: 'R' } },
      { name: 'update is still forbidden', method: 'PUT', path: '/v2/roles/r-${run}', as: 'alice', body: { name: 'R2', description: '' } },
    ],
  },
  {
    name: 'grant-through-group',
    covers: 'grant-via-group',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'groups and authorizations via REST'),
    steps: [
      createAlice,
      setup('POST', '/v2/groups', { groupId: 'g-${run}', name: 'G' }),
      setup('PUT', '/v2/groups/g-${run}/users/alice-${run}', undefined, { expect: 204 }),
      grant('GROUP', 'g-${run}', 'GROUP', ['READ']),
      visible('/v2/groups/g-${run}'),
      { name: 'read a group through group membership', method: 'GET', path: '/v2/groups/g-${run}', as: 'alice' },
    ],
  },
  {
    name: 'grant-through-role',
    covers: 'grant-via-role',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'roles and authorizations via REST'),
    steps: [
      createAlice,
      setup('POST', '/v2/roles', { roleId: 'r-${run}', name: 'R' }),
      setup('PUT', '/v2/roles/r-${run}/users/alice-${run}', undefined, { expect: 204 }),
      grant('ROLE', 'r-${run}', 'ROLE', ['READ']),
      visible('/v2/roles/r-${run}'),
      { name: 'read a role through role membership', method: 'GET', path: '/v2/roles/r-${run}', as: 'alice' },
      { name: 'my roles', method: 'GET', path: '/v2/authentication/me', as: 'alice', fields: ['username', 'roles', 'groups', 'tenants'] },
    ],
  },
  {
    // Basic authentication carries no token claims, so a mapping rule can only
    // be exercised here as an entity (create, assign, read back). Its effect on
    // an OIDC caller is covered by Nano's OIDC tests; see README.md.
    name: 'mapping-rule-grant-wiring',
    covers: 'grant-via-mapping-rule',
    pending: pending([ENTITIES, ENDPOINTS], 'mapping rules via REST'),
    steps: [
      setup('POST', '/v2/mapping-rules', { mappingRuleId: 'm-${run}', claimName: 'department', claimValue: 'ops', name: 'M' }),
      setup('POST', '/v2/roles', { roleId: 'r-${run}', name: 'R' }),
      setup('PUT', '/v2/roles/r-${run}/mapping-rules/m-${run}', undefined, { expect: 204 }),
      grant('MAPPING_RULE', 'm-${run}', 'PROCESS_DEFINITION', ['READ_PROCESS_DEFINITION']),
      visible('/v2/mapping-rules/m-${run}'),
      indexed('/v2/roles/r-${run}/mapping-rules/search'),
      indexed('/v2/authorizations/search', { filter: { ownerId: 'm-${run}', ownerType: 'MAPPING_RULE' } }),
      { name: 'read the mapping rule', method: 'GET', path: '/v2/mapping-rules/m-${run}' },
      { name: 'role lists its mapping rule', method: 'POST', path: '/v2/roles/r-${run}/mapping-rules/search', body: {}, fields: PAGE },
      { name: 'grant is listed for the mapping rule', method: 'POST', path: '/v2/authorizations/search', body: { filter: { ownerId: 'm-${run}', ownerType: 'MAPPING_RULE' } }, fields: PAGE },
    ],
  },
  {
    name: 'wildcard-resource-id',
    covers: 'wildcard',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'authorizations via REST'),
    steps: [
      createAlice,
      setup('POST', '/v2/roles', { roleId: 'ra-${run}', name: 'A' }),
      setup('POST', '/v2/roles', { roleId: 'rb-${run}', name: 'B' }),
      grant('USER', 'alice-${run}', 'ROLE', ['READ'], { resourceId: 'ra-${run}' }),
      visible('/v2/roles/ra-${run}'),
      visible('/v2/roles/rb-${run}'),
      { name: 'specific id: granted role', method: 'GET', path: '/v2/roles/ra-${run}', as: 'alice' },
      { name: 'specific id: other role', method: 'GET', path: '/v2/roles/rb-${run}', as: 'alice' },
      grant('USER', 'alice-${run}', 'ROLE', ['READ']),
      { name: 'wildcard: other role', method: 'GET', path: '/v2/roles/rb-${run}', as: 'alice' },
    ],
  },
  {
    name: 'create-process-instance-needs-grant',
    covers: 'create-process-instance',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'PROCESS_DEFINITION:CREATE_PROCESS_INSTANCE checks'),
    steps: [
      createAlice,
      deploy,
      { name: 'create without a grant', method: 'POST', path: '/v2/process-instances', as: 'alice', body: { processDefinitionId: PROCESS_ID }, fields: ['status', 'title', 'type'] },
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['CREATE_PROCESS_INSTANCE'], { resourceId: PROCESS_ID }),
      { name: 'create with a grant', method: 'POST', path: '/v2/process-instances', as: 'alice', body: { processDefinitionId: PROCESS_ID }, fields: ['processDefinitionId', 'processInstanceKey'] },
    ],
  },
  {
    name: 'job-activation-is-filtered-by-grant',
    covers: 'job-operations',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'PROCESS_DEFINITION:UPDATE_PROCESS_INSTANCE checks on jobs'),
    steps: [
      createAlice,
      deploy,
      startInstance,
      { name: 'activate without a grant', method: 'POST', path: '/v2/jobs/activation', as: 'alice', body: { type: 'identity-parity-${run}', timeout: 60000, maxJobsToActivate: 1, worker: 'parity' }, fields: JOB },
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['UPDATE_PROCESS_INSTANCE'], { resourceId: PROCESS_ID }),
      setup('POST', '/v2/jobs/activation', { type: 'identity-parity-${run}', timeout: 60000, maxJobsToActivate: 1, worker: 'parity' }, {
        as: 'alice',
        expect: 200,
        save: { jobKey: 'jobs.0.jobKey' },
      }),
      { name: 'complete with a grant', method: 'POST', path: '/v2/jobs/${jobKey}/completion', as: 'alice', body: {} },
    ],
  },
  {
    // The built-in role probes only show that a task-worker can ACTIVATE a job;
    // this one proves the role's permissions actually work end to end: a
    // task-worker principal activates and completes a job, and a principal
    // without the role can neither activate it nor complete it.
    name: 'task-worker-activates-and-completes-a-job',
    covers: 'job-operations',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'the task-worker role grants on job activation and completion'),
    steps: [
      createAlice,
      createBob,
      deploy,
      startInstance,
      setup('PUT', '/v2/roles/task-worker/users/alice-${run}', undefined, { expect: 204 }),
      { name: 'no role: activate jobs', method: 'POST', path: '/v2/jobs/activation', as: 'bob', body: activation, fields: JOB },
      { name: 'task-worker: activate jobs', method: 'POST', path: '/v2/jobs/activation', as: 'alice', body: activation, fields: JOB, save: { jobKey: 'jobs.0.jobKey' } },
      { name: 'no role: complete the activated job', method: 'POST', path: '/v2/jobs/${jobKey}/completion', as: 'bob', body: {}, fields: [] },
      { name: 'task-worker: complete the activated job', method: 'POST', path: '/v2/jobs/${jobKey}/completion', as: 'alice', body: {}, fields: [] },
      // The completion took effect: the instance moved on to the user task.
      indexed('/v2/user-tasks/search', { filter: { processInstanceKey: '${instanceKey}' } }),
      { name: 'the instance reached the user task', method: 'POST', path: '/v2/user-tasks/search', body: { filter: { processInstanceKey: '${instanceKey}' } }, fields: ['items.0.elementId', 'page.totalItems', 'page.hasMoreTotalItems'] },
    ],
  },
  {
    name: 'user-task-grant-by-assignee-property',
    covers: 'user-task-grant-by-property',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'USER_TASK property-based grants (8.9)'),
    steps: [
      createAlice,
      deploy,
      startInstance,
      ...completeServiceTask,
      waitForUserTask,
      { name: 'complete own task without a grant', method: 'POST', path: '/v2/user-tasks/${userTaskKey}/completion', as: 'alice', body: {}, fields: ['status', 'title', 'type'] },
      grant('USER', 'alice-${run}', 'USER_TASK', ['READ', 'COMPLETE'], { resourcePropertyName: 'assignee' }),
      { name: 'read own task with the assignee grant', method: 'GET', path: '/v2/user-tasks/${userTaskKey}', as: 'alice', fields: ['assignee', 'elementId', 'state'] },
      { name: 'complete own task with the assignee grant', method: 'POST', path: '/v2/user-tasks/${userTaskKey}/completion', as: 'alice', body: {} },
    ],
  },
  {
    name: 'search-is-filtered-by-read',
    covers: 'search-filtering',
    pending: pending([ENTITIES, ENDPOINTS, FILTERED], 'READ filtering of search results'),
    steps: [
      createAlice,
      deploy,
      setup('POST', '/v2/process-instances', { processDefinitionId: PROCESS_ID }, {
        expect: 200,
        save: { instanceKey: 'processInstanceKey', definitionKey: 'processDefinitionKey' },
      }),
      indexed('/v2/process-instances/search', { filter: { processDefinitionId: PROCESS_ID } }),
      { name: 'search without a grant', method: 'POST', path: '/v2/process-instances/search', as: 'alice', body: { filter: { processDefinitionId: PROCESS_ID } }, fields: PAGE },
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['READ_PROCESS_INSTANCE'], { resourceId: PROCESS_ID }),
      { name: 'search with a grant', method: 'POST', path: '/v2/process-instances/search', as: 'alice', body: { filter: { processDefinitionId: PROCESS_ID } }, fields: PAGE },
      { name: 'get the definition without READ_PROCESS_DEFINITION', method: 'GET', path: '/v2/process-definitions/${definitionKey}', as: 'alice', fields: ['status', 'title'] },
    ],
  },
  {
    name: 'authentication-me',
    covers: 'authentication-me',
    pending: pending([ENDPOINTS], 'GET /v2/authentication/me'),
    steps: [
      { name: 'me as the admin', method: 'GET', path: '/v2/authentication/me', fields: ['username', 'displayName', 'email', 'roles', 'tenants', 'groups', 'authorizedComponents'] },
      createAlice,
      { name: 'me as a fresh user', method: 'GET', path: '/v2/authentication/me', as: 'alice', fields: ['username', 'displayName', 'email', 'roles', 'tenants', 'groups'] },
    ],
  },
  {
    name: 'identity-crud-validation-errors',
    covers: 'identity-crud-validation',
    pending: pending([ENTITIES, ENDPOINTS], 'identity REST endpoints'),
    steps: [
      { name: 'user without username', method: 'POST', path: '/v2/users', body: { password: 'x', name: 'n', email: 'n@example.com' } },
      { name: 'user with a bad email', method: 'POST', path: '/v2/users', body: { username: 'v-${run}', password: 'x', name: 'n', email: 'not-an-email' } },
      createAlice,
      { name: 'duplicate user', method: 'POST', path: '/v2/users', body: { username: 'alice-${run}', password: 'x', name: 'n', email: 'n@example.com' } },
      { name: 'unknown user', method: 'GET', path: '/v2/users/nobody-${run}' },
      { name: 'role id with illegal characters', method: 'POST', path: '/v2/roles', body: { roleId: 'bad role ${run}!', name: 'R' } },
      { name: 'unknown role', method: 'GET', path: '/v2/roles/nobody-${run}' },
      { name: 'unknown group', method: 'DELETE', path: '/v2/groups/nobody-${run}' },
      { name: 'authorization with an unknown permission', method: 'POST', path: '/v2/authorizations', body: { ownerType: 'USER', ownerId: 'alice-${run}', resourceType: 'ROLE', resourceId: '*', permissionTypes: ['FLY'] } },
      { name: 'authorization with a permission the resource lacks', method: 'POST', path: '/v2/authorizations', body: { ownerType: 'USER', ownerId: 'alice-${run}', resourceType: 'ROLE', resourceId: '*', permissionTypes: ['CREATE_PROCESS_INSTANCE'] } },
      { name: 'mapping rule without a claim', method: 'POST', path: '/v2/mapping-rules', body: { mappingRuleId: 'm-${run}', name: 'M', claimValue: 'v' } },
    ],
  },
  {
    name: 'audit-log-records-identity-operations',
    covers: 'audit-log',
    pending: pending([ENTITIES, ENDPOINTS, AUDIT], 'user-operations audit log (8.9)'),
    steps: [
      createAlice,
      indexed('/v2/audit-logs/search', { filter: { entityType: 'USER', entityKey: 'alice-${run}' } }),
      {
        name: 'audit entry for creating the user',
        method: 'POST',
        path: '/v2/audit-logs/search',
        body: { filter: { entityType: 'USER', entityKey: 'alice-${run}' } },
        fields: PAGE,
      },
    ],
  },
  {
    // Completing a job is a write on the instance: a worker that holds a job
    // key it did not activate must still be denied without the grant.
    name: 'job-completion-needs-grant',
    covers: 'job-operations',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'PROCESS_DEFINITION:UPDATE_PROCESS_INSTANCE checks on job completion'),
    steps: [
      createAlice,
      deploy,
      startInstance,
      completeServiceTask[0],
      { name: 'complete a job without a grant', method: 'POST', path: '/v2/jobs/${jobKey}/completion', as: 'alice', body: {}, fields: ['status', 'title'] },
      { name: 'fail a job without a grant', method: 'POST', path: '/v2/jobs/${jobKey}/failure', as: 'alice', body: { retries: 1, errorMessage: 'x' }, fields: ['status', 'title'] },
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['READ_PROCESS_INSTANCE'], { resourceId: PROCESS_ID }),
      { name: 'complete a job with only a read grant', method: 'POST', path: '/v2/jobs/${jobKey}/completion', as: 'alice', body: {}, fields: ['status', 'title'] },
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['UPDATE_PROCESS_INSTANCE'], { resourceId: PROCESS_ID }),
      { name: 'complete a job with the grant', method: 'POST', path: '/v2/jobs/${jobKey}/completion', as: 'alice', body: {} },
    ],
  },
  {
    // The task is assigned to alice; being the assignee is not itself a
    // permission, and a read grant does not imply complete.
    name: 'user-task-completion-needs-grant',
    covers: 'user-task-grant-by-property',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'USER_TASK:COMPLETE checks on completion'),
    steps: [
      createAlice,
      deploy,
      startInstance,
      ...completeServiceTask,
      waitForUserTask,
      { name: 'complete an assigned task without a grant', method: 'POST', path: '/v2/user-tasks/${userTaskKey}/completion', as: 'alice', body: {}, fields: ['status', 'title'] },
      grant('USER', 'alice-${run}', 'USER_TASK', ['READ']),
      // Read-only: UPDATE_USER_TASK itself authorizes completion (see the
      // update scenario below), so granting it here would consume the task.
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['READ_USER_TASK'], { resourceId: PROCESS_ID }),
      { name: 'complete with read grants only', method: 'POST', path: '/v2/user-tasks/${userTaskKey}/completion', as: 'alice', body: {}, fields: ['status', 'title'] },
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['COMPLETE_USER_TASK'], { resourceId: OTHER_PROCESS_ID }),
      { name: 'complete with a grant on another process', method: 'POST', path: '/v2/user-tasks/${userTaskKey}/completion', as: 'alice', body: {}, fields: ['status', 'title'] },
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['COMPLETE_USER_TASK'], { resourceId: PROCESS_ID }),
      { name: 'complete with the grant', method: 'POST', path: '/v2/user-tasks/${userTaskKey}/completion', as: 'alice', body: {} },
    ],
  },
  {
    // UPDATE_USER_TASK authorizes completion too (spec/user-tasks.yaml), on a
    // fresh task so the negative probes above stay read-only.
    name: 'user-task-completion-via-update-grant',
    covers: 'user-task-grant-by-property',
    pending: pending([ENTITIES, ENDPOINTS, ENFORCED], 'PROCESS_DEFINITION:UPDATE_USER_TASK authorizes completion'),
    steps: [
      createAlice,
      deploy,
      startInstance,
      ...completeServiceTask,
      waitForUserTask,
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['READ_USER_TASK', 'UPDATE_USER_TASK'], { resourceId: PROCESS_ID }),
      { name: 'complete with an update grant', method: 'POST', path: '/v2/user-tasks/${userTaskKey}/completion', as: 'alice', body: {} },
    ],
  },
  {
    name: 'search-does-not-leak-across-processes',
    covers: 'search-filtering',
    pending: pending([ENTITIES, ENDPOINTS, FILTERED], 'READ filtering of search results per process'),
    steps: [
      createAlice,
      deploy,
      { ...deploy, bpmn: bpmnFor(OTHER_PROCESS_ID) },
      setup('POST', '/v2/process-instances', { processDefinitionId: PROCESS_ID }, { expect: 200 }),
      setup('POST', '/v2/process-instances', { processDefinitionId: OTHER_PROCESS_ID }, { expect: 200 }),
      ...crossProcessSearches('no grant'),
      grant('USER', 'alice-${run}', 'PROCESS_DEFINITION', ['READ_PROCESS_DEFINITION', 'READ_PROCESS_INSTANCE'], { resourceId: PROCESS_ID }),
      ...crossProcessSearches('grant on one process'),
    ],
  },
  ...BUILT_IN_ROLE_PROBES,
  ...USER_TASK_PATHS,
];
