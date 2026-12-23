//! `getProcessInstanceSequenceFlows` (#3206, #3241), authorized per flow by
//! the process it was taken under (#2704). Kept out of `main.rs` per the
//! line ratchet (#3380).

use crate::*;

impl ServerImpl {
    /// `getProcessInstanceSequenceFlows` (#3206): the sequence flows the
    /// instance took, projected from `SequenceFlowTaken` by flow id (#3241),
    /// or for a legacy event without one as a `(source, target)` pair
    /// resolved from the definition XML ([`sequence_flow_ids`]). An unknown
    /// instance yields an empty list.
    pub(crate) async fn get_process_instance_sequence_flows_impl(
        &self,
        path_params: &models::GetProcessInstanceSequenceFlowsPathParams,
    ) -> Result<apis::process_instance::GetProcessInstanceSequenceFlowsResponse, ()> {
        use apis::process_instance::GetProcessInstanceSequenceFlowsResponse as Resp;
        let Ok(key) = path_params.process_instance_key.parse::<u64>() else {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!(
                    "Process instance key '{}' is not a valid key.",
                    path_params.process_instance_key
                ),
            )));
        };
        let Some(instance) = self.store.process_instance(key) else {
            // #2704: an instance not projected here (another node's, or
            // unknown) is `403` when the caller cannot read it.
            return Ok(match self.instance_read_denied(key).await {
                Some(crate::read_authz::InstanceReadRefusal::Forbidden(p)) => {
                    Resp::Status403_Forbidden(p)
                }
                Some(crate::read_authz::InstanceReadRefusal::Unavailable(p)) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)
                }
                None => Resp::Status200_TheProcessInstanceSequenceFlowsResult(
                    models::ProcessInstanceSequenceFlowsQueryResult { items: Vec::new() },
                ),
            });
        };
        // #2704: each taken flow is authorized by the process it was taken
        // under, as Camunda filters on the flow row's own process id, not by
        // the instance's current process: after a migration, a reader of the
        // target only does not see the flows taken under the source, and a
        // reader of the source only still does. A flow of unknown origin is
        // shown only to a caller who may read every process. A caller who
        // may read neither the instance's process nor any of its flows is
        // `403`.
        let scope = self.read_scope(ReadFamily::ProcessInstance).await;
        let (taken_ids, taken_pairs) = visible_taken_flows(
            &scope,
            self.store.sequence_flow_ids_taken(key),
            self.store.sequence_flows_taken(key),
        );
        if taken_ids.is_empty()
            && taken_pairs.is_empty()
            && !scope.admits(&instance.process_definition_id)
        {
            return Ok(Resp::Status403_Forbidden(
                ReadFamily::ProcessInstance.forbidden(),
            ));
        }
        let xml = instance
            .process_definition_key
            .parse::<u64>()
            .ok()
            // A deleted definition whose history was kept still resolves.
            .and_then(|k| self.store.history_definition_xml(k))
            .unwrap_or_default();
        let root =
            readstore::RootResolver::new(|k| self.store.process_instance(k)).root_of_row(&instance);
        let items = sequence_flow_ids(&xml, &taken_ids, &taken_pairs)
            .into_iter()
            .map(|flow_id| models::ProcessInstanceSequenceFlowResult {
                sequence_flow_id: flow_id.clone(),
                process_instance_key: models::ProcessInstanceKey(key.to_string()),
                root_process_instance_key: types::Nullable::Present(models::ProcessInstanceKey(
                    root.to_string(),
                )),
                process_definition_key: types::Nullable::Present(models::ProcessDefinitionKey(
                    instance.process_definition_key.clone(),
                )),
                process_definition_id: types::Nullable::Present(
                    instance.process_definition_id.clone(),
                ),
                element_id: flow_id,
                tenant_id: "<default>".to_string(),
            })
            .collect();
        Ok(Resp::Status200_TheProcessInstanceSequenceFlowsResult(
            models::ProcessInstanceSequenceFlowsQueryResult { items },
        ))
    }
}
