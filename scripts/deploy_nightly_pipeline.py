"""
Deploy the "Nightly Silver-Gold Refresh" Data Pipeline definition to the existing
pipeline item via the Fabric REST API - hand-authored pipeline-content.json, same
approach as the semantic model (TMDL) and reports (PBIR): author the definition
locally, deploy via API, no portal drag-and-drop.

Why not build this in the portal's pipeline canvas instead: the canvas got stuck in
a reload loop in the browser-automation tool used for this session (confirmed via
repeated identical network requests, not just slow loading) - a tool limitation,
not a reason to abandon the native-Fabric-pipeline approach. The DataPipeline item
type still fully supports API-authored definitions per the official schema at
https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/datapipeline-definition

Activities:
  1. Run Silver Transform  (TridentNotebook -> silver_transform)
  2. Run Gold Transform    (TridentNotebook -> gold_transform, depends on #1 Succeeded)
  3. Send Success Email    (Office365Email, depends on #2 Succeeded)
  4. Send Failure Email - Silver (Office365Email, depends on #1 Failed)
  5. Send Failure Email - Gold   (Office365Email, depends on #2 Failed)

Office365Email activities are only included once an Office 365 Outlook connection
has been created (interactively, via OAuth sign-in in the portal - this cannot be
done via API/service principal, per Microsoft's documented restriction that the
Outlook activity requires delegated user auth, not application/service-principal
auth). Pass --no-email to deploy just the two Notebook activities first.

Usage:
    python deploy_nightly_pipeline.py --no-email
    python deploy_nightly_pipeline.py --connection-id <office365-connection-guid>
"""
import base64
import json
import sys

sys.path.insert(0, "scripts")
from fabric_create_item import get_fabric_token, WORKSPACE_ID  # noqa: E402

import requests

PIPELINE_ITEM_ID = "93d58556-c9b9-470d-9c9b-478a94a59a2e"
PIPELINE_NAME = "Nightly Silver-Gold Refresh"
SILVER_NOTEBOOK_ID = "08254667-3354-4744-8619-46f8d9caf5d9"
GOLD_NOTEBOOK_ID = "66217506-7c8e-4198-b1d4-da5cda70fe38"
RECIPIENT = "moyinoluwafalana@gmail.com"

NOTEBOOK_POLICY = {
    "timeout": "0.06:00:00",
    "retry": 0,
    "retryIntervalInSeconds": 30,
    "secureOutput": False,
    "secureInput": False,
}


def notebook_activity(name, notebook_id, depends_on=None):
    return {
        "name": name,
        "type": "TridentNotebook",
        "dependsOn": depends_on or [],
        "policy": NOTEBOOK_POLICY,
        "typeProperties": {
            "notebookId": notebook_id,
            "workspaceId": WORKSPACE_ID,
        },
    }


def email_activity(name, depends_on, connection_id, subject, body):
    return {
        "name": name,
        "type": "Office365Email",
        "dependsOn": depends_on,
        "typeProperties": {
            "to": RECIPIENT,
            "subject": subject,
            "body": body,
        },
        "externalReferences": {"connection": connection_id},
    }


def build_pipeline_content(connection_id):
    activities = [
        notebook_activity("Run Silver Transform", SILVER_NOTEBOOK_ID),
        notebook_activity(
            "Run Gold Transform",
            GOLD_NOTEBOOK_ID,
            depends_on=[{"activity": "Run Silver Transform", "dependencyConditions": ["Succeeded"]}],
        ),
    ]

    if connection_id:
        activities.append(email_activity(
            "Send Success Email",
            [{"activity": "Run Gold Transform", "dependencyConditions": ["Succeeded"]}],
            connection_id,
            "Blu Nightly Pipeline - Success",
            "The nightly Silver->Gold refresh completed successfully.",
        ))
        activities.append(email_activity(
            "Send Failure Email - Silver",
            [{"activity": "Run Silver Transform", "dependencyConditions": ["Failed"]}],
            connection_id,
            "Blu Nightly Pipeline - FAILED (Silver)",
            "The nightly pipeline failed during the Silver transform step (silver_transform notebook). Check the notebook run history in the Blu Analytics workspace for details.",
        ))
        activities.append(email_activity(
            "Send Failure Email - Gold",
            [{"activity": "Run Gold Transform", "dependencyConditions": ["Failed"]}],
            connection_id,
            "Blu Nightly Pipeline - FAILED (Gold)",
            "The nightly pipeline failed during the Gold transform step (gold_transform notebook). Check the notebook run history in the Blu Analytics workspace for details.",
        ))

    return {
        "properties": {
            "description": "Nightly Bronze-independent refresh: runs silver_transform then gold_transform, emails on success/failure.",
            "activities": activities,
        }
    }


def rename_item(token, name):
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ITEM_ID}"
    resp = requests.patch(url, headers={"Authorization": f"Bearer {token}"}, json={"displayName": name})
    if resp.status_code not in (200, 202):
        raise RuntimeError(f"Rename failed ({resp.status_code}): {resp.text}")
    print(f"Renamed item to '{name}'")


def update_definition(token, content):
    payload_b64 = base64.b64encode(json.dumps(content, indent=2).encode("utf-8")).decode("ascii")
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ITEM_ID}/updateDefinition"
    body = {
        "definition": {
            "parts": [
                {"path": "pipeline-content.json", "payload": payload_b64, "payloadType": "InlineBase64"}
            ]
        }
    }
    resp = requests.post(url, headers={"Authorization": f"Bearer {token}"}, json=body)
    if resp.status_code == 200:
        print("Pipeline definition updated.")
        return
    if resp.status_code == 202:
        print("Pipeline definition update in progress (LRO)... treating as accepted.")
        return
    raise RuntimeError(f"updateDefinition failed ({resp.status_code}): {resp.text}")


def main():
    connection_id = None
    if "--connection-id" in sys.argv:
        connection_id = sys.argv[sys.argv.index("--connection-id") + 1]
    elif "--no-email" not in sys.argv:
        print("Pass --no-email or --connection-id <guid>")
        sys.exit(1)

    token = get_fabric_token()
    rename_item(token, PIPELINE_NAME)
    content = build_pipeline_content(connection_id)
    update_definition(token, content)
    print(json.dumps(content, indent=2))


if __name__ == "__main__":
    main()
