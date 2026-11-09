import { mockLogger } from '@n8n/backend-test-utils';
import type { WorkflowEntity, WorkflowHistory, WorkflowRepository } from '@n8n/db';
import { mock } from 'jest-mock-extended';
import type { InstanceSettings } from 'n8n-core';
import type {
	WorkflowParameters,
	INode,
	INodeType,
	INodeTypeDescription,
	WorkflowActivateMode,
} from 'n8n-workflow';
import { Workflow } from 'n8n-workflow';

import { ActiveWorkflowManager } from '@/active-workflow-manager';
import type { NodeTypes } from '@/node-types';
import type { Push } from '@/push';
import type { Publisher } from '@/scaling/pubsub/publisher.service';
import type { WorkflowSharingService } from '@/workflows/workflow-sharing.service';
import { WorkflowPushNotifier } from '@/workflows/workflow-push-notifier.service';

describe('ActiveWorkflowManager', () => {
	let activeWorkflowManager: ActiveWorkflowManager;
	const instanceSettings = mock<InstanceSettings>({ isMultiMain: false });
	const nodeTypes = mock<NodeTypes>();
	const workflowRepository = mock<WorkflowRepository>();

	beforeEach(() => {
		jest.clearAllMocks();
		activeWorkflowManager = new ActiveWorkflowManager(
			mockLogger(),
			mock(),
			mock(),
			mock(),
			mock(),
			nodeTypes,
			mock(),
			workflowRepository,
			mock(),
			mock(),
			mock(),
			mock(),
			mock(),
			instanceSettings,
			mock(),
			mock(),
			mock(),
		);
	});

	describe('checkIfWorkflowCanBeActivated', () => {
		const disabledNode = mock<INode>({ type: 'triggerNode', disabled: true });
		const unknownNode = mock<INode>({ type: 'unknownNode' });
		const noTriggersNode = mock<INode>({ type: 'noTriggersNode' });
		const pollNode = mock<INode>({ type: 'pollNode' });
		const triggerNode = mock<INode>({ type: 'triggerNode' });
		const webhookNode = mock<INode>({ type: 'webhookNode' });

		nodeTypes.getByNameAndVersion.mockImplementation((type) => {
			// TODO: getByNameAndVersion signature needs to be updated to allow returning undefined
			if (type === 'unknownNode') return undefined as unknown as INodeType;
			const partial: Partial<INodeType> = {
				poll: undefined,
				trigger: undefined,
				webhook: undefined,
				description: mock<INodeTypeDescription>({
					properties: [],
				}),
			};
			if (type === 'pollNode') partial.poll = jest.fn();
			if (type === 'triggerNode') partial.trigger = jest.fn();
			if (type === 'webhookNode') partial.webhook = jest.fn();
			return mock(partial);
		});

		test.each([
			['should skip disabled nodes', disabledNode, [], false],
			['should skip nodes marked as ignored', triggerNode, ['triggerNode'], false],
			['should skip unknown nodes', unknownNode, [], false],
			['should skip nodes with no trigger method', noTriggersNode, [], false],
			['should activate if poll method exists', pollNode, [], true],
			['should activate if trigger method exists', triggerNode, [], true],
			['should activate if webhook method exists', webhookNode, [], true],
		])('%s', async (_, node, ignoredNodes, expected) => {
			const workflow = new Workflow(mock<WorkflowParameters>({ nodeTypes, nodes: [node] }));
			const canBeActivated = activeWorkflowManager.checkIfWorkflowCanBeActivated(
				workflow,
				ignoredNodes,
			);
			expect(canBeActivated).toBe(expected);
		});
	});

	describe('shouldAddWebhooks', () => {
		describe('if leader', () => {
			beforeAll(() => {
				Object.assign(instanceSettings, { isLeader: true, isFollower: false });
			});

			test('should return `true` for `init`', () => {
				// ensure webhooks are populated on init: https://github.com/n8n-io/n8n/pull/8830
				const result = activeWorkflowManager.shouldAddWebhooks('init');
				expect(result).toBe(true);
			});

			test('should return `true` for `leadershipChange`', () => {
				const result = activeWorkflowManager.shouldAddWebhooks('leadershipChange');
				expect(result).toBe(true);
			});

			test('should return `true` for `update` or `activate`', () => {
				const modes = ['update', 'activate'] as WorkflowActivateMode[];
				for (const mode of modes) {
					const result = activeWorkflowManager.shouldAddWebhooks(mode);
					expect(result).toBe(true);
				}
			});
		});

		describe('if follower', () => {
			beforeAll(() => {
				Object.assign(instanceSettings, { isLeader: false, isFollower: true });
			});

			test('should return `false` for `update` or `activate`', () => {
				const modes = ['update', 'activate'] as WorkflowActivateMode[];
				for (const mode of modes) {
					const result = activeWorkflowManager.shouldAddWebhooks(mode);
					expect(result).toBe(false);
				}
			});
		});

		describe('add', () => {
			test.each<[WorkflowActivateMode]>([['init'], ['leadershipChange']])(
				'should skip inactive workflow in `%s` activation mode',
				async (mode) => {
					const checkSpy = jest.spyOn(activeWorkflowManager, 'checkIfWorkflowCanBeActivated');
					const addWebhooksSpy = jest.spyOn(activeWorkflowManager, 'addWebhooks');
					const addTriggersAndPollersSpy = jest.spyOn(
						activeWorkflowManager,
						'addTriggersAndPollers',
					);
					workflowRepository.findById.mockResolvedValue(
						mock<WorkflowEntity>({ active: false, activeVersionId: null, activeVersion: null }),
					);

					const added = await activeWorkflowManager.add('some-id', mode);

					expect(checkSpy).not.toHaveBeenCalled();
					expect(addWebhooksSpy).not.toHaveBeenCalled();
					expect(addTriggersAndPollersSpy).not.toHaveBeenCalled();
					expect(added).toEqual({ triggersAndPollers: false, webhooks: false });
				},
			);
		});
	});

	describe('addActiveWorkflows', () => {
		test('should prevent concurrent activations', async () => {
			const getAllActiveIds = jest.spyOn(workflowRepository, 'getAllActiveIds');

			workflowRepository.getAllActiveIds.mockImplementation(
				async () => await new Promise((resolve) => setTimeout(() => resolve(['workflow-1']), 50)),
			);

			await Promise.all([
				activeWorkflowManager.addActiveWorkflows('init'),
				activeWorkflowManager.addActiveWorkflows('leadershipChange'),
			]);

			expect(getAllActiveIds).toHaveBeenCalledTimes(1);
		});
	});

<<<<<<< HEAD
=======
	describe('policy enforcement', () => {
		// `chunk` coerces an unset `activationBatchSize` to 0 and yields no batches, so
		// the startup loop would silently never run.
		const policyWorkflowsConfig = mock<WorkflowsConfig>({
			useWorkflowPublicationService: false,
			activationBatchSize: 1,
		});
		const activationErrorsService = mock<ActivationErrorsService>();
		const activeWorkflowTriggers = mock<ActiveWorkflowTriggers>();
		const errorReporter = mock<ErrorReporter>();
		const publisher = mock<Publisher>();

		const VERSION_NODES = [{ id: 'node-1', name: 'Active trigger' } as INode];
		const DRAFT_NODES = [{ id: 'node-2', name: 'Draft node' } as INode];

		const makeManager = () =>
			new ActiveWorkflowManager(
				mockLogger(),
				errorReporter,
				activeWorkflowTriggers,
				mock(),
				nodeTypes,
				mock(),
				workflowRepository,
				activationErrorsService,
				mock(),
				mock(),
				instanceSettings,
				publisher,
				policyWorkflowsConfig,
				mock<TriggerExecutionContextFactory>(),
				mock(),
				mock(),
				mock(), // scheduleTriggerJobRegistrar
				mock(), // pollTriggerJobRegistrar
				policyEnforcementService,
				ownershipService,
			);

		const makeWorkflow = (overrides: Partial<WorkflowEntity> = {}) =>
			mock<WorkflowEntity>({
				id: 'wf-1',
				name: 'My workflow',
				active: true,
				isArchived: false,
				activeVersionId: 'v1',
				// Differs from the published version on purpose: only the latter runs.
				nodes: DRAFT_NODES,
				activeVersion: mock<WorkflowHistory>({
					versionId: 'v1',
					nodes: VERSION_NODES,
					connections: {},
				}),
				...overrides,
			});

		beforeEach(() => {
			Object.assign(instanceSettings, { isLeader: true, isFollower: false });
			activeWorkflowManager = makeManager();
		});

		test('enforces with the published version nodes, not the draft', async () => {
			workflowRepository.findById.mockResolvedValue(makeWorkflow());

			// Registration fails here (no real node types); the check runs before it.
			await activeWorkflowManager.add('wf-1', 'activate').catch(() => {});

			expect(policyEnforcementService.enforceWorkflowPublish).toHaveBeenCalledExactlyOnceWith(
				{
					workflow: { id: 'wf-1', name: 'My workflow', nodes: VERSION_NODES },
					projectId: 'project-1',
				},
				{ kind: 'system', reason: 'activation' },
			);
		});

		test('registers nothing and records an activation error when policy blocks', async () => {
			workflowRepository.findById.mockResolvedValue(makeWorkflow());
			const addWebhooksSpy = vi.spyOn(activeWorkflowManager, 'addWebhooks');
			const addNonWebhookTriggersSpy = vi.spyOn(activeWorkflowManager, 'addNonWebhookTriggers');
			policyEnforcementService.enforceWorkflowPublish.mockRejectedValue(
				new PolicyViolationError([
					{ kind: 'node-type-unavailable', checkId: 'check-1', message: 'Blocked by policy' },
				]),
			);

			await expect(activeWorkflowManager.add('wf-1', 'activate')).rejects.toBeInstanceOf(
				PolicyViolationError,
			);

			expect(addWebhooksSpy).not.toHaveBeenCalled();
			expect(addNonWebhookTriggersSpy).not.toHaveBeenCalled();
			expect(activationErrorsService.register).toHaveBeenCalledWith('wf-1', 'Blocked by policy');
		});

		test('does not enforce for a workflow that is no longer active', async () => {
			workflowRepository.findById.mockResolvedValue(
				makeWorkflow({ active: false, activeVersionId: null, activeVersion: null }),
			);

			await activeWorkflowManager.add('wf-1', 'init');

			expect(policyEnforcementService.enforceWorkflowPublish).not.toHaveBeenCalled();
		});

		// An unevaluated project rule is not a passed one, so the lookup is unguarded.
		test('propagates a failed ownership lookup instead of policing a null scope', async () => {
			workflowRepository.findById.mockResolvedValue(makeWorkflow());
			ownershipService.getWorkflowProjectCached.mockRejectedValue(new Error('no owner row'));

			await expect(activeWorkflowManager.add('wf-1', 'activate')).rejects.toThrow('no owner row');

			expect(policyEnforcementService.enforceWorkflowPublish).not.toHaveBeenCalled();
		});

		// A feature that is merely absent must not cost a lookup on every activation.
		test('does not resolve ownership when no check is registered', async () => {
			policyEnforcementService.hasChecksFor.mockReturnValue(false);
			workflowRepository.findById.mockResolvedValue(makeWorkflow());

			await activeWorkflowManager.add('wf-1', 'activate').catch(() => {});

			expect(ownershipService.getWorkflowProjectCached).not.toHaveBeenCalled();
			expect(policyEnforcementService.enforceWorkflowPublish).not.toHaveBeenCalled();
		});

		test('does not enforce for an archived workflow', async () => {
			workflowRepository.findById.mockResolvedValue(makeWorkflow({ isArchived: true }));

			await activeWorkflowManager.add('wf-1', 'activate');

			expect(policyEnforcementService.enforceWorkflowPublish).not.toHaveBeenCalled();
		});

		describe('on multi-main', () => {
			beforeEach(() => {
				Object.assign(instanceSettings, { isMultiMain: true });
				workflowRepository.findById.mockResolvedValue(makeWorkflow());
			});

			afterEach(() => {
				Object.assign(instanceSettings, { isMultiMain: false });
			});

			test('enforces before forwarding the activation to the leader', async () => {
				await activeWorkflowManager.add('wf-1', 'activate');

				expect(policyEnforcementService.enforceWorkflowPublish).toHaveBeenCalledOnce();
				expect(publisher.publishCommand).toHaveBeenCalledExactlyOnceWith({
					command: 'add-webhooks-triggers-and-pollers',
					payload: { workflowId: 'wf-1', activeVersionId: 'v1', activationMode: 'activate' },
				});
			});

			test('throws the refusal to the caller and forwards nothing when policy blocks', async () => {
				policyEnforcementService.enforceWorkflowPublish.mockRejectedValue(
					new PolicyViolationError([
						{ kind: 'node-type-unavailable', checkId: 'check-1', message: 'Blocked by policy' },
					]),
				);

				await expect(activeWorkflowManager.add('wf-1', 'activate')).rejects.toBeInstanceOf(
					PolicyViolationError,
				);

				expect(publisher.publishCommand).not.toHaveBeenCalled();
			});
		});

		// Already queued for an unrelated transient failure: if policy then blocks it,
		// the retry must drop it rather than reschedule forever.
		test('drops a queued retry when policy blocks on the retry attempt', async () => {
			vi.useFakeTimers();
			try {
				const dbWorkflow = makeWorkflow();
				workflowRepository.findById.mockResolvedValue(dbWorkflow);
				const manager = activeWorkflowManager as unknown as {
					addQueuedWorkflowActivation: (
						mode: WorkflowActivateMode,
						workflow: WorkflowEntity,
					) => void;
					queuedActivations: Record<string, unknown>;
				};

				manager.addQueuedWorkflowActivation('update', dbWorkflow);
				expect(manager.queuedActivations['wf-1']).toBeDefined();

				policyEnforcementService.enforceWorkflowPublish.mockRejectedValue(
					new PolicyViolationError([
						{ kind: 'node-type-unavailable', checkId: 'check-1', message: 'Blocked by policy' },
					]),
				);

				await vi.runOnlyPendingTimersAsync();

				expect(manager.queuedActivations['wf-1']).toBeUndefined();
				// Nor a fault report: the refusal is expected and permanent.
				expect(errorReporter.error).not.toHaveBeenCalled();
			} finally {
				vi.useRealTimers();
			}
		});

		// A refusal, not a failure: the owner's error automation must not fire.
		test('does not run the error workflow when policy blocks at startup', async () => {
			workflowRepository.getAllActiveIds.mockResolvedValue(['wf-1']);
			workflowRepository.findById.mockResolvedValue(makeWorkflow());
			policyEnforcementService.enforceWorkflowPublish.mockRejectedValue(
				new PolicyViolationError([
					{ kind: 'node-type-unavailable', checkId: 'check-1', message: 'Blocked by policy' },
				]),
			);
			const errorWorkflowSpy = vi.spyOn(activeWorkflowManager, 'executeErrorWorkflow');

			await activeWorkflowManager.addActiveWorkflows('init');

			expect(errorWorkflowSpy).not.toHaveBeenCalled();
			// Nor a fault report, or every restart alerts on an expected refusal.
			expect(errorReporter.error).not.toHaveBeenCalled();
		});

		// A block is permanent, so the indefinite retry must not pick it up.
		test('does not queue a startup retry when policy blocks', async () => {
			workflowRepository.getAllActiveIds.mockResolvedValue(['wf-1']);
			workflowRepository.findById.mockResolvedValue(makeWorkflow());
			policyEnforcementService.enforceWorkflowPublish.mockRejectedValue(
				new PolicyViolationError([
					{ kind: 'node-type-unavailable', checkId: 'check-1', message: 'Blocked by policy' },
				]),
			);
			const queueSpy = vi.spyOn(
				activeWorkflowManager as unknown as { addQueuedWorkflowActivation: () => void },
				'addQueuedWorkflowActivation',
			);

			await activeWorkflowManager.addActiveWorkflows('init');

			expect(queueSpy).not.toHaveBeenCalled();
		});
	});

	describe('reactivation backoff', () => {
		const dbWorkflow = mock<WorkflowEntity>({ id: 'wf-1', name: 'My workflow' });
		const activated = { webhooks: false, triggersAndPollers: true };
		let manager: {
			addQueuedWorkflowActivation: (mode: WorkflowActivateMode, workflow: WorkflowEntity) => void;
		};

		beforeEach(() => {
			vi.useFakeTimers();
			manager = activeWorkflowManager as unknown as typeof manager;
			vi.spyOn(activeWorkflowManager, 'add').mockResolvedValue(activated);
		});

		afterEach(() => {
			vi.useRealTimers();
		});

		/** Queues a reactivation and checks that the retry runs after `delayMs`, not before. */
		const expectRetryAfter = async (delayMs: number) => {
			const add = vi.mocked(activeWorkflowManager.add);
			const callsBefore = add.mock.calls.length;
			manager.addQueuedWorkflowActivation('activate', dbWorkflow);
			await vi.advanceTimersByTimeAsync(delayMs - 1);
			expect(add).toHaveBeenCalledTimes(callsBefore);
			await vi.advanceTimersByTimeAsync(1);
			expect(add).toHaveBeenCalledTimes(callsBefore + 1);
		};

		test('starts at the initial delay for a first failure', async () => {
			await expectRetryAfter(1000);
		});

		test('continues the backoff when the trigger fails again right after a successful reactivation', async () => {
			await expectRetryAfter(1000);
			await expectRetryAfter(2000);
			await expectRetryAfter(4000);
			await expectRetryAfter(8000);
		});

		test('starts the backoff over once the trigger stayed up for the stable period', async () => {
			await expectRetryAfter(1000);
			await expectRetryAfter(2000);

			await vi.advanceTimersByTimeAsync(60_001);

			await expectRetryAfter(1000);
		});

		test('needs the same stable period after a long wait as after a short one', async () => {
			let delay = 1000;
			while (delay <= 128_000) {
				await expectRetryAfter(delay);
				delay *= 2;
			}

			await vi.advanceTimersByTimeAsync(60_001);

			await expectRetryAfter(1000);
		});

		test('continues the backoff when the trigger fails while the activation call still runs', async () => {
			await expectRetryAfter(1000);

			// The second attempt starts its triggers, then keeps running its final writes
			const activation = createDeferredPromise<typeof activated>();
			vi.mocked(activeWorkflowManager.add).mockReturnValueOnce(activation.promise);
			await expectRetryAfter(2000);

			// The trigger fails during those writes
			await expectRetryAfter(4000);

			activation.resolve(activated);
			await expectRetryAfter(8000);
		});

		test('does not count the activation setup time as uptime', async () => {
			await expectRetryAfter(1000);

			// The second attempt spends 20 s in setup before its triggers run
			const activation = createDeferredPromise<typeof activated>();
			vi.mocked(activeWorkflowManager.add).mockReturnValueOnce(activation.promise);
			await expectRetryAfter(2000);
			await vi.advanceTimersByTimeAsync(20_000);
			activation.resolve(activated);

			// The trigger then runs for 45 s, short of the stable period
			await vi.advanceTimersByTimeAsync(45_000);
			await expectRetryAfter(4000);
		});

		test('forgets the backoff of a workflow removed while its activation call still runs', async () => {
			await expectRetryAfter(1000);
			const activation = createDeferredPromise<typeof activated>();
			vi.mocked(activeWorkflowManager.add).mockReturnValueOnce(activation.promise);
			await expectRetryAfter(2000);

			await activeWorkflowManager.remove('wf-1');
			activation.resolve(activated);
			await vi.advanceTimersByTimeAsync(0);

			await expectRetryAfter(1000);
		});

		test('starts the backoff over after the workflow is removed', async () => {
			await expectRetryAfter(1000);
			await expectRetryAfter(2000);

			await activeWorkflowManager.remove('wf-1');

			await expectRetryAfter(1000);
		});

		test('starts the backoff over after the leader handles a removal command', async () => {
			await expectRetryAfter(1000);
			await expectRetryAfter(2000);

			await activeWorkflowManager.handleRemoveNonWebhookTriggers({ workflowId: 'wf-1' });

			await expectRetryAfter(1000);
		});

		test('forgets every backoff on leader stepdown', async () => {
			await expectRetryAfter(1000);
			await expectRetryAfter(2000);

			await activeWorkflowManager.removeAllNonWebhookTriggerWorkflows();

			await expectRetryAfter(1000);
		});
	});

	describe('handleAddWebhooksAndNonWebhookTriggers', () => {
		const push = mock<Push>();
		const publisher = mock<Publisher>();
		const workflowSharingService = mock<WorkflowSharingService>();
		const workflowPushNotifier = new WorkflowPushNotifier(push, workflowSharingService);
		const sharedUserIds = ['user-1', 'user-2'];

		beforeEach(() => {
			workflowSharingService.getUserIdsWithAccessToWorkflowSafe.mockResolvedValue(sharedUserIds);
			publisher.publishCommand.mockResolvedValue(undefined);
			activeWorkflowManager = new ActiveWorkflowManager(
				mockLogger(),
				mock(),
				mock(),
				mock(),
				nodeTypes,
				mock(),
				workflowRepository,
				mock(),
				mock(),
				mock(),
				instanceSettings,
				publisher,
				mock(),
				mock<TriggerExecutionContextFactory>(),
				mock(),
				mock(), // scheduleTriggerJobRegistrar
				mock(), // pollTriggerJobRegistrar
				workflowPushNotifier,
				policyEnforcementService,
				ownershipService,
			);
		});

		// The leader's generic failure path clears `activeVersionId`. A refusal must not
		// unpublish a workflow — that decision is not this path's to make.
		test('does not unpublish the workflow when policy blocks the forwarded activation', async () => {
			const violation = new PolicyViolationError([
				{ kind: 'node-type-unavailable', checkId: 'check-1', message: 'Blocked by policy' },
			]);
			vi.spyOn(activeWorkflowManager, 'add').mockRejectedValue(violation);
			const clearWebhooksSpy = vi.spyOn(activeWorkflowManager, 'clearWebhooks');
			const removeTriggersSpy = vi.spyOn(activeWorkflowManager, 'removeNonWebhookTriggers');

			await activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
				workflowId: 'wf-1',
				activeVersionId: 'v1',
				activationMode: 'init',
			});

			expect(workflowRepository.update).not.toHaveBeenCalled();
			expect(clearWebhooksSpy).not.toHaveBeenCalled();
			expect(removeTriggersSpy).not.toHaveBeenCalled();
			// The user is still told why it did not start.
			expect(push.sendToUsers.mock.calls.map(([msg]) => msg.type)).toContain(
				'workflowFailedToActivate',
			);
		});

		test('should include nodeId in broadcast when error has node', async () => {
			const triggerNode = mock<INode>({ id: 'node-123', name: 'Linear Trigger' });
			const activationError = new WorkflowActivationError('Invalid role: admin required', {
				node: triggerNode,
			});

			vi.spyOn(activeWorkflowManager, 'add').mockRejectedValue(activationError);

			await activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
				workflowId: 'wf-1',
				activeVersionId: 'v1',
				activationMode: 'activate',
			});

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{
					type: 'workflowFailedToActivate',
					data: {
						workflowId: 'wf-1',
						errorMessage: 'Invalid role: admin required',
						nodeId: 'node-123',
					},
				},
				sharedUserIds,
			);

			expect(publisher.publishCommand).toHaveBeenCalledWith({
				command: 'display-workflow-activation-error',
				payload: {
					workflowId: 'wf-1',
					errorMessage: 'Invalid role: admin required',
					nodeId: 'node-123',
				},
			});
		});

		test('should not include nodeId in broadcast when error has no node', async () => {
			vi.spyOn(activeWorkflowManager, 'add').mockRejectedValue(new Error('Some error'));

			await activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
				workflowId: 'wf-1',
				activeVersionId: 'v1',
				activationMode: 'activate',
			});

			expect(push.sendToUsers).toHaveBeenCalledWith(
				{
					type: 'workflowFailedToActivate',
					data: { workflowId: 'wf-1', errorMessage: 'Some error' },
				},
				sharedUserIds,
			);
		});

		test('should tear down partial registrations before deactivating when activation fails', async () => {
			vi.spyOn(activeWorkflowManager, 'add').mockRejectedValue(new Error('Some error'));
			const callOrder: string[] = [];
			vi.spyOn(activeWorkflowManager, 'clearWebhooks').mockImplementation(async () => {
				callOrder.push('clearWebhooks');
			});
			vi.spyOn(activeWorkflowManager, 'removeNonWebhookTriggers').mockImplementation(async () => {
				callOrder.push('removeNonWebhookTriggers');
			});
			workflowRepository.update.mockImplementation(async () => {
				callOrder.push('update');
				return {} as UpdateResult;
			});

			await activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
				workflowId: 'wf-1',
				activeVersionId: 'v1',
				activationMode: 'activate',
			});

			expect(callOrder).toEqual(['clearWebhooks', 'removeNonWebhookTriggers', 'update']);
			expect(workflowRepository.update).toHaveBeenCalledWith('wf-1', {
				active: false,
				activeVersionId: null,
			});
		});

		test('should still deactivate the workflow when the teardown fails', async () => {
			vi.spyOn(activeWorkflowManager, 'add').mockRejectedValue(new Error('Some error'));
			vi.spyOn(activeWorkflowManager, 'clearWebhooks').mockResolvedValue();
			vi.spyOn(activeWorkflowManager, 'removeNonWebhookTriggers').mockRejectedValue(
				new Error('teardown failed'),
			);

			await activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
				workflowId: 'wf-1',
				activeVersionId: 'v1',
				activationMode: 'activate',
			});

			expect(workflowRepository.update).toHaveBeenCalledWith('wf-1', {
				active: false,
				activeVersionId: null,
			});
		});

		test('should still remove triggers when webhook cleanup fails', async () => {
			vi.spyOn(activeWorkflowManager, 'add').mockRejectedValue(new Error('Some error'));
			vi.spyOn(activeWorkflowManager, 'clearWebhooks').mockRejectedValue(
				new Error('webhook cleanup failed'),
			);
			const removeNonWebhookTriggers = vi
				.spyOn(activeWorkflowManager, 'removeNonWebhookTriggers')
				.mockResolvedValue();

			await activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
				workflowId: 'wf-1',
				activeVersionId: 'v1',
				activationMode: 'activate',
			});

			expect(removeNonWebhookTriggers).toHaveBeenCalledWith('wf-1');
			expect(workflowRepository.update).toHaveBeenCalledWith('wf-1', {
				active: false,
				activeVersionId: null,
			});
		});

		test('should push workflowActivated to accessible users and relay it on successful activation', async () => {
			vi.spyOn(activeWorkflowManager, 'add').mockResolvedValue({
				webhooks: true,
				triggersAndPollers: true,
			});

			await activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
				workflowId: 'wf-1',
				activeVersionId: 'v1',
				activationMode: 'activate',
			});

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{ type: 'workflowActivated', data: { workflowId: 'wf-1', activeVersionId: 'v1' } },
				sharedUserIds,
			);
			expect(publisher.publishCommand).toHaveBeenCalledWith({
				command: 'display-workflow-activation',
				payload: { workflowId: 'wf-1', activeVersionId: 'v1' },
			});
			expect(workflowRepository.update).not.toHaveBeenCalled();
		});

		test('should not roll back a successfully activated workflow when nobody can be resolved to notify', async () => {
			vi.spyOn(activeWorkflowManager, 'add').mockResolvedValue({
				webhooks: true,
				triggersAndPollers: true,
			});
			workflowSharingService.getUserIdsWithAccessToWorkflowSafe.mockResolvedValueOnce([]);

			await activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
				workflowId: 'wf-1',
				activeVersionId: 'v1',
				activationMode: 'activate',
			});

			expect(push.sendToUsers).toHaveBeenCalledWith(
				{ type: 'workflowActivated', data: { workflowId: 'wf-1', activeVersionId: 'v1' } },
				[],
			);
			expect(publisher.publishCommand).toHaveBeenCalledWith({
				command: 'display-workflow-activation',
				payload: { workflowId: 'wf-1', activeVersionId: 'v1' },
			});
			expect(workflowRepository.update).not.toHaveBeenCalled();
		});

		test('should not roll back a successfully activated workflow even if the recipient lookup itself throws', async () => {
			vi.spyOn(activeWorkflowManager, 'add').mockResolvedValue({
				webhooks: true,
				triggersAndPollers: true,
			});
			workflowSharingService.getUserIdsWithAccessToWorkflowSafe.mockRejectedValueOnce(
				new Error('db unavailable'),
			);

			await expect(
				activeWorkflowManager.handleAddWebhooksAndNonWebhookTriggers({
					workflowId: 'wf-1',
					activeVersionId: 'v1',
					activationMode: 'activate',
				}),
			).rejects.toThrow('db unavailable');

			expect(workflowRepository.update).not.toHaveBeenCalled();
			expect(push.sendToUsers).not.toHaveBeenCalledWith(
				expect.objectContaining({ type: 'workflowFailedToActivate' }),
				expect.anything(),
			);
		});
	});

	describe('display and removal pubsub handlers', () => {
		const push = mock<Push>();
		const publisher = mock<Publisher>();
		const workflowSharingService = mock<WorkflowSharingService>();
		const workflowPushNotifier = new WorkflowPushNotifier(push, workflowSharingService);
		const sharedUserIds = ['user-1', 'user-2'];

		beforeEach(() => {
			vi.clearAllMocks();
			workflowSharingService.getUserIdsWithAccessToWorkflowSafe.mockResolvedValue(sharedUserIds);
			activeWorkflowManager = new ActiveWorkflowManager(
				mockLogger(),
				mock(),
				mock(),
				mock(),
				nodeTypes,
				mock(),
				workflowRepository,
				mock(),
				mock(),
				mock(),
				instanceSettings,
				publisher,
				mock(),
				mock<TriggerExecutionContextFactory>(),
				mock(),
				mock(), // scheduleTriggerJobRegistrar
				mock(), // pollTriggerJobRegistrar
				workflowPushNotifier,
				policyEnforcementService,
				ownershipService,
			);
		});

		test.each([
			{
				name: 'handleDisplayWorkflowActivation',
				call: async () =>
					await activeWorkflowManager.handleDisplayWorkflowActivation({
						workflowId: 'wf-1',
						activeVersionId: 'v1',
					}),
				expectedMsg: {
					type: 'workflowActivated',
					data: { workflowId: 'wf-1', activeVersionId: 'v1' },
				},
			},
			{
				name: 'handleDisplayWorkflowDeactivation',
				call: async () =>
					await activeWorkflowManager.handleDisplayWorkflowDeactivation({ workflowId: 'wf-1' }),
				expectedMsg: { type: 'workflowDeactivated', data: { workflowId: 'wf-1' } },
			},
			{
				name: 'handleDisplayWorkflowActivationError',
				call: async () =>
					await activeWorkflowManager.handleDisplayWorkflowActivationError({
						workflowId: 'wf-1',
						errorMessage: 'boom',
						nodeId: 'node-1',
					}),
				expectedMsg: {
					type: 'workflowFailedToActivate',
					data: {
						workflowId: 'wf-1',
						errorMessage: 'boom',
						errorDescription: undefined,
						nodeId: 'node-1',
					},
				},
			},
		])('$name sends its push message only to accessible users', async ({ call, expectedMsg }) => {
			await call();

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(expectedMsg, sharedUserIds);
		});

		test('handleRemoveNonWebhookTriggers sends workflowDeactivated only to accessible users and relays it', async () => {
			vi.spyOn(activeWorkflowManager, 'removeActivationError').mockResolvedValue();
			vi.spyOn(activeWorkflowManager, 'removeNonWebhookTriggers').mockResolvedValue();

			await activeWorkflowManager.handleRemoveNonWebhookTriggers({ workflowId: 'wf-1' });

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{ type: 'workflowDeactivated', data: { workflowId: 'wf-1' } },
				sharedUserIds,
			);
			expect(publisher.publishCommand).toHaveBeenCalledWith({
				command: 'display-workflow-deactivation',
				payload: { workflowId: 'wf-1' },
			});
		});
	});

>>>>>>> b43750c4 (fix(core): Keep retry backoff when a trigger fails right after reactivation (#43105))
	describe('activateWorkflow', () => {
		beforeEach(() => {
			// Set up as leader to allow workflow activation
			Object.assign(instanceSettings, { isLeader: true });
		});

		test('should use active version when calling executeErrorWorkflow on activation failure', async () => {
			// Create different nodes for draft vs active version
			const draftNodes = [
				{
					id: 'draft-node-1',
					name: 'Draft Webhook',
					type: 'n8n-nodes-base.webhook',
					typeVersion: 1,
					position: [0, 0] as [number, number],
					parameters: {},
				},
			];

			const activeNodes = [
				{
					id: 'active-node-1',
					name: 'Active Webhook',
					type: 'n8n-nodes-base.webhook',
					typeVersion: 1,
					position: [0, 0] as [number, number],
					parameters: {},
				},
			];

			const activeVersion = mock<WorkflowHistory>({
				versionId: 'v1',
				workflowId: 'workflow-1',
				nodes: activeNodes,
				connections: {},
				authors: 'test-user',
				createdAt: new Date(),
				updatedAt: new Date(),
			});

			const workflowEntity = mock<WorkflowEntity>({
				id: 'workflow-1',
				name: 'Test Workflow',
				active: true,
				activeVersionId: activeVersion.versionId,
				nodes: draftNodes,
				connections: {},
				activeVersion,
			});

			workflowRepository.findById.mockResolvedValue(workflowEntity);

			// Mock the add method to throw an error (simulating activation failure)
			jest.spyOn(activeWorkflowManager, 'add').mockRejectedValue(new Error('Authorization failed'));

			const executeErrorWorkflowSpy = jest
				.spyOn(activeWorkflowManager, 'executeErrorWorkflow')
				.mockImplementation(() => {});

			await activeWorkflowManager['activateWorkflow']('workflow-1', 'init');

			expect(executeErrorWorkflowSpy).toHaveBeenCalled();

			// Get the workflow data that was passed to executeErrorWorkflow
			const callArgs = executeErrorWorkflowSpy.mock.calls[0];
			const workflowData = callArgs[1];

			expect(workflowData.nodes).toEqual(activeNodes);
			expect(workflowData.nodes[0].name).toBe('Active Webhook');
		});
	});

	describe('handleAddWebhooksTriggersAndPollers', () => {
		const push = mock<Push>();
		const publisher = mock<Publisher>();
		const workflowSharingService = mock<WorkflowSharingService>();
		const workflowPushNotifier = new WorkflowPushNotifier(push, workflowSharingService);
		const sharedUserIds = ['user-1', 'user-2'];

		beforeEach(() => {
			jest.clearAllMocks();
			workflowSharingService.getUserIdsWithAccessToWorkflowSafe.mockResolvedValue(sharedUserIds);
			publisher.publishCommand.mockResolvedValue(undefined);
			activeWorkflowManager = new ActiveWorkflowManager(
				mockLogger(),
				mock(),
				mock(),
				mock(),
				mock(),
				nodeTypes,
				mock(),
				workflowRepository,
				mock(),
				mock(),
				mock(),
				mock(),
				mock(),
				instanceSettings,
				publisher,
				mock(),
				workflowPushNotifier,
			);
		});

		test('pushes `workflowActivated` only to users with workflow access on successful activation', async () => {
			jest.spyOn(activeWorkflowManager, 'add').mockResolvedValue({
				webhooks: true,
				triggersAndPollers: true,
			});

			await activeWorkflowManager.handleAddWebhooksTriggersAndPollers({ workflowId: 'wf-1' });

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{ type: 'workflowActivated', data: { workflowId: 'wf-1' } },
				sharedUserIds,
			);
			expect(publisher.publishCommand).toHaveBeenCalledWith({
				command: 'display-workflow-activation',
				payload: { workflowId: 'wf-1' },
			});
		});

		test('pushes `workflowFailedToActivate` only to users with workflow access when activation fails', async () => {
			jest.spyOn(activeWorkflowManager, 'add').mockRejectedValue(new Error('Some error'));

			await activeWorkflowManager.handleAddWebhooksTriggersAndPollers({ workflowId: 'wf-1' });

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{
					type: 'workflowFailedToActivate',
					data: { workflowId: 'wf-1', errorMessage: 'Some error' },
				},
				sharedUserIds,
			);
			expect(publisher.publishCommand).toHaveBeenCalledWith({
				command: 'display-workflow-activation-error',
				payload: { workflowId: 'wf-1', errorMessage: 'Some error' },
			});
		});

		test('does not roll back a successfully activated workflow when nobody can be resolved to notify', async () => {
			jest.spyOn(activeWorkflowManager, 'add').mockResolvedValue({
				webhooks: true,
				triggersAndPollers: true,
			});
			workflowSharingService.getUserIdsWithAccessToWorkflowSafe.mockResolvedValueOnce([]);

			await activeWorkflowManager.handleAddWebhooksTriggersAndPollers({ workflowId: 'wf-1' });

			expect(push.sendToUsers).toHaveBeenCalledWith(
				{ type: 'workflowActivated', data: { workflowId: 'wf-1' } },
				[],
			);
			expect(publisher.publishCommand).toHaveBeenCalledWith({
				command: 'display-workflow-activation',
				payload: { workflowId: 'wf-1' },
			});
			expect(workflowRepository.update).not.toHaveBeenCalled();
		});

		test('does not roll back a successfully activated workflow even if the recipient lookup itself throws', async () => {
			jest.spyOn(activeWorkflowManager, 'add').mockResolvedValue({
				webhooks: true,
				triggersAndPollers: true,
			});
			workflowSharingService.getUserIdsWithAccessToWorkflowSafe.mockRejectedValueOnce(
				new Error('db unavailable'),
			);

			await expect(
				activeWorkflowManager.handleAddWebhooksTriggersAndPollers({ workflowId: 'wf-1' }),
			).rejects.toThrow('db unavailable');

			expect(workflowRepository.update).not.toHaveBeenCalled();
			expect(push.sendToUsers).not.toHaveBeenCalledWith(
				expect.objectContaining({ type: 'workflowFailedToActivate' }),
				expect.anything(),
			);
		});
	});

	describe('display and removal pubsub handlers', () => {
		const push = mock<Push>();
		const publisher = mock<Publisher>();
		const workflowSharingService = mock<WorkflowSharingService>();
		const workflowPushNotifier = new WorkflowPushNotifier(push, workflowSharingService);
		const sharedUserIds = ['user-1', 'user-2'];

		beforeEach(() => {
			jest.clearAllMocks();
			workflowSharingService.getUserIdsWithAccessToWorkflowSafe.mockResolvedValue(sharedUserIds);
			publisher.publishCommand.mockResolvedValue(undefined);
			activeWorkflowManager = new ActiveWorkflowManager(
				mockLogger(),
				mock(),
				mock(),
				mock(),
				mock(),
				nodeTypes,
				mock(),
				workflowRepository,
				mock(),
				mock(),
				mock(),
				mock(),
				mock(),
				instanceSettings,
				publisher,
				mock(),
				workflowPushNotifier,
			);
		});

		test('pushes `workflowActivated` only to users with workflow access', async () => {
			await activeWorkflowManager.handleDisplayWorkflowActivation({ workflowId: 'wf-1' });

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{ type: 'workflowActivated', data: { workflowId: 'wf-1' } },
				sharedUserIds,
			);
		});

		test('pushes `workflowDeactivated` only to users with workflow access', async () => {
			await activeWorkflowManager.handleDisplayWorkflowDeactivation({ workflowId: 'wf-1' });

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{ type: 'workflowDeactivated', data: { workflowId: 'wf-1' } },
				sharedUserIds,
			);
		});

		test('pushes `workflowFailedToActivate` only to users with workflow access', async () => {
			await activeWorkflowManager.handleDisplayWorkflowActivationError({
				workflowId: 'wf-1',
				errorMessage: 'Some error',
			});

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{
					type: 'workflowFailedToActivate',
					data: { workflowId: 'wf-1', errorMessage: 'Some error' },
				},
				sharedUserIds,
			);
		});

		test('pushes `workflowDeactivated` only to users with workflow access and relays it to followers on removal', async () => {
			await activeWorkflowManager.handleRemoveTriggersAndPollers({ workflowId: 'wf-1' });

			expect(workflowSharingService.getUserIdsWithAccessToWorkflowSafe).toHaveBeenCalledWith(
				'wf-1',
			);
			expect(push.sendToUsers).toHaveBeenCalledWith(
				{ type: 'workflowDeactivated', data: { workflowId: 'wf-1' } },
				sharedUserIds,
			);
			expect(publisher.publishCommand).toHaveBeenCalledWith({
				command: 'display-workflow-deactivation',
				payload: { workflowId: 'wf-1' },
			});
		});
	});
});
