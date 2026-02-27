import json
import logging
import time
from datetime import datetime, timedelta, timezone

import azure.functions as func
import azurefunctions.extensions.bindings.blob as blob
from azure.identity import ClientSecretCredential
from azure.mgmt.compute import ComputeManagementClient
from azure.storage.blob import BlobServiceClient

# NOTE: Deploy this function on a Premium or Dedicated App Service Plan and set
# "functionTimeout": "02:30:00" in host.json so the 2-hour retry loop can run.


TENANT_ID = "<tenant_id>"
CLIENT_ID = "<client_id>"
CLIENT_SECRET = "<client_secret>"

STORAGE_ACCOUNT = "<storageaccount>"
FAILURE_CONTAINER_NAME = "<FailureContainerName>"

# Seconds after DetectedAt before first VM state check
DETECTED_INITIAL_WAIT_SECONDS = 30
# Poll interval while waiting for VM to shut down (seconds)
SHUTDOWN_POLL_SECONDS = 30
# How long to wait for each restart operation to complete (seconds)
VM_RESTART_WAIT_SECONDS = 5 * 60          # 5 minutes
# Pause between retry attempts (seconds)
RETRY_INTERVAL_SECONDS = 15 * 60         # 15 minutes
# Total window before giving up (seconds)
MAX_DURATION_SECONDS = 2 * 60 * 60       # 2 hours

# VM power states that indicate the machine is fully off
_SHUTDOWN_STATES = {"powerstate/stopped", "powerstate/deallocated"}

def _get_vm_power_state(compute_client: ComputeManagementClient, resource_group: str, vm_name: str) -> str:
    """Return the normalised power state string, e.g. 'powerstate/running'."""
    iv = compute_client.virtual_machines.instance_view(resource_group, vm_name)
    for status in iv.statuses:
        if status.code and status.code.lower().startswith("powerstate/"):
            return status.code.lower()
    return "powerstate/unknown"


def _wait_for_shutdown(
    compute_client: ComputeManagementClient,
    resource_group: str,
    vm_name: str,
    detected_at: datetime,
) -> None:
    """
    1. Sleep until DETECTED_INITIAL_WAIT_SECONDS after detected_at.
    2. Poll every SHUTDOWN_POLL_SECONDS until the VM power state is
       stopped or deallocated.
    """
    # ── Step 1: wait until 30 s after DetectedAt ─────────────────────────────
    target_check_time = detected_at + timedelta(seconds=DETECTED_INITIAL_WAIT_SECONDS)
    wait_secs = (target_check_time - datetime.now(timezone.utc)).total_seconds()
    if wait_secs > 0:
        logging.info(
            "Waiting %.1f s (until 30 s after DetectedAt=%s) before first state check…",
            wait_secs, detected_at.isoformat()
        )
        time.sleep(wait_secs)

    # ── Step 2: poll until shutdown confirmed ────────────────────────────────
    poll = 1
    while True:
        power_state = _get_vm_power_state(compute_client, resource_group, vm_name)
        logging.info(
            "Shutdown poll %d: VM '%s' power state = '%s'",
            poll, vm_name, power_state
        )
        if power_state in _SHUTDOWN_STATES:
            logging.info("VM '%s' is fully shut down (%s). Proceeding to restart.", vm_name, power_state)
            return
        logging.info(
            "VM '%s' not yet shut down (state='%s'). Waiting %d s before rechecking…",
            vm_name, power_state, SHUTDOWN_POLL_SECONDS
        )
        time.sleep(SHUTDOWN_POLL_SECONDS)
        poll += 1


app = func.FunctionApp()


#def restart_vm_on_blob_trigger(myblob: func.InputStream) -> None:
@app.blob_trigger(
    arg_name="myblob",
    path="spotvmentity/RestartVM/{name}",
    connection="AzureWebJobsStorage"
)
def restart_vm_on_blob_trigger(myblob: blob.BlobClient) -> None:
    """
    Triggered when a new JSON blob is created in spotvmentity/RestartVM/.
    Reads VMName, SubscriptionId, and ResourceGroup from the payload and
    attempts to restart the VM.  Retries every 15 minutes for up to 2 hours.
    On permanent failure writes the entity to spotvmentity/RestartVMFailure/.
    """
    #logging.info("Blob trigger fired for: %s  (size: %d bytes)", myblob.name, myblob.length)
    logging.info("Blob trigger fired for: %s  (size: %d bytes)", myblob.blob_name, myblob.get_blob_properties().size)

    # ── Parse payload ────────────────────────────────────────────────────────
    try:
        #payload = json.loads(myblob.read().decode("utf-8"))
        payload = json.loads(myblob.download_blob().readall().decode("utf-8"))
    except Exception as exc:
        logging.error("Failed to parse JSON payload: %s", exc)
        return

    vm_name         = payload.get("VMName")
    subscription_id = payload.get("SubscriptionId")
    resource_group  = payload.get("ResourceGroup")
    detected_at_raw = payload.get("DetectedAt")

    if not vm_name or not subscription_id or not resource_group:
        logging.error(
            "Payload is missing required fields (VMName, SubscriptionId, ResourceGroup). "
            "Payload keys present: %s", list(payload.keys())
        )
        return

    # Parse DetectedAt; fall back to now if missing / unparseable
    try:
        detected_at = datetime.fromisoformat(detected_at_raw)
        if detected_at.tzinfo is None:
            detected_at = detected_at.replace(tzinfo=timezone.utc)
    except Exception:
        logging.warning("Could not parse DetectedAt='%s'; using current time.", detected_at_raw)
        detected_at = datetime.now(timezone.utc)

    logging.info(
        "Target VM: '%s'  |  ResourceGroup: '%s'  |  Subscription: '%s'",
        vm_name, resource_group, subscription_id
    )

    # ── Auth / clients ───────────────────────────────────────────────────────
    credential      = ClientSecretCredential(TENANT_ID, CLIENT_ID, CLIENT_SECRET)
    compute_client  = ComputeManagementClient(credential, subscription_id)

    # ── Wait for VM to shut down before attempting restart ───────────────────
    try:
        _wait_for_shutdown(compute_client, resource_group, vm_name, detected_at)
    except Exception as exc:
        logging.error("Error while waiting for VM shutdown: %s", exc)
        # Continue anyway – the restart attempt below will surface any real problem

    # ── Retry loop ───────────────────────────────────────────────────────────
    start_time  = time.monotonic()
    attempt     = 0
    last_error  = None

    while True:
        attempt += 1
        elapsed = time.monotonic() - start_time
        logging.info(
            "Attempt %d  |  elapsed %.0f s  |  Issuing restart for '%s'",
            attempt, elapsed, vm_name
        )

        try:
            poller = compute_client.virtual_machines.begin_start(
                resource_group, vm_name
            )
            # Block until the long-running operation finishes or times out.
            poller.wait(timeout=VM_RESTART_WAIT_SECONDS)
            status = poller.status()
            logging.info("Restart operation finished with status: %s", status)

            if status == "Succeeded":
                logging.info(
                    "VM '%s' restarted successfully on attempt %d (%.0f s elapsed).",
                    vm_name, attempt, time.monotonic() - start_time
                )
                return  # ✔ done

            last_error = f"Operation status was '{status}' on attempt {attempt}"
            logging.warning(last_error)

        except Exception as exc:
            last_error = str(exc)
            logging.error("Error on attempt %d: %s", attempt, exc)

        # ── Check whether we still have time for another attempt ─────────────
        elapsed = time.monotonic() - start_time
        time_remaining = MAX_DURATION_SECONDS - elapsed

        if time_remaining < RETRY_INTERVAL_SECONDS:
            # Not enough budget for a full retry cycle – give up
            logging.error(
                "Cannot fit another retry within the 2-hour window "
                "(%.0f s remaining). Giving up after %d attempt(s).",
                time_remaining, attempt
            )
            break

        logging.info(
            "Waiting %d minutes before next attempt (%.0f s / %.0f s elapsed)…",
            RETRY_INTERVAL_SECONDS // 60, elapsed, MAX_DURATION_SECONDS
        )
        time.sleep(RETRY_INTERVAL_SECONDS)

    # ── Write failure entity ─────────────────────────────────────────────────
    original_filename = myblob.name.split("/")[-1]
    failure_blob_name = f"{FAILURE_CONTAINER_NAME}/{original_filename}"

    failure_payload = dict(payload)
    failure_payload["FailureTimestamp"] = datetime.now(timezone.utc).isoformat()
    failure_payload["FailureReason"] = (
        f"Failed to restart VM '{vm_name}' after {attempt} attempt(s) "
        f"over ~2 hours. Last error: {last_error}"
    )

    try:
        blob_service_client = BlobServiceClient(
            account_url=f"https://{STORAGE_ACCOUNT}.blob.core.windows.net",
            credential=credential
        )
        failure_blob_client = blob_service_client.get_blob_client(
            container=FAILURE_CONTAINER_NAME,
            blob=failure_blob_name
        )
        failure_blob_client.upload_blob(
            json.dumps(failure_payload, indent=2).encode("utf-8"),
            overwrite=True
        )
        logging.info(
            "Failure entity written to %s/%s", FAILURE_CONTAINER_NAME, failure_blob_name
        )
    except Exception as exc:
        logging.error("Failed to write failure entity to blob storage: %s", exc)
