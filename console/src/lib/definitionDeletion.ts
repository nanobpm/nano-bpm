// Delete one process definition version with its history (#2875): the console's
// one call site of `POST /v2/resources/{resourceKey}/deletion`, through the
// generated Camunda REST client (src/gen-c8, see openapi-ts.config.ts).
//
// Always sends `deleteHistory: true` (Operate's "Delete process definition"
// removes the definition and all its finished instances). A rejection (409
// while instances run, 401/403) rejects with the server's message.
import { deleteResource } from "../gen-c8/sdk.gen";

export async function deleteProcessDefinitionVersion(
  processDefinitionKey: string,
): Promise<{ batchOperationKey?: string }> {
  const { data } = await deleteResource({
    path: { resourceKey: processDefinitionKey },
    body: { deleteHistory: true },
    throwOnError: true,
  });
  const key = data.batchOperation?.batchOperationKey;
  return key ? { batchOperationKey: key } : {};
}
