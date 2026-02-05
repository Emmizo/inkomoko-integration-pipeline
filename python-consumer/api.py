"""
REST API for the Python consumer (exposes data via Swagger UI).

This API allows you to inspect what the consumer has processed:
- Latest merged payloads
- Latest customer/inventory snapshots
- Consumer status and metrics
"""

import json
import logging
import threading
from typing import Any, Dict, Optional

from flask import Flask
from flask_restx import Api, Resource, fields

log = logging.getLogger("api")

# Global reference to the consumer instance (set by consumer.py)
_consumer_instance: Optional[Any] = None


def set_consumer(consumer: Any) -> None:
    """Set the consumer instance so the API can access its data."""
    global _consumer_instance
    _consumer_instance = consumer


app = Flask(__name__)
# Show all endpoints for each tag expanded by default in Swagger UI
app.config["SWAGGER_UI_DOC_EXPANSION"] = "list"
api = Api(
    app,
    version="1.0",
    title="Python Consumer API",
    description=(
        "REST API to inspect the integration pipeline consumer state.\n\n"
        "**X-Fields (optional):** Use this header to request only specific fields (smaller response).\n"
        "- For **GET /consumer/status** try: `connected,hasCustomerData,hasInventoryData,idempotencyCacheSize`\n"
        "- For **GET /consumer/latest-merged** try: `customerData,inventoryData,idempotencyKey,mergedAt`\n"
        "Leave empty to get the full response."
    ),
    doc="/swagger-ui/",  # Swagger UI will be at /swagger-ui/
)

# Root route redirects to Swagger UI
@app.route("/")
def index():
    """Redirect to Swagger UI."""
    from flask import redirect
    return redirect("/swagger-ui/")

# Namespace for consumer endpoints
ns = api.namespace("consumer", description="Consumer state and data")

# Response models
merged_payload_model = api.model(
    "MergedPayload",
    {
        "customerData": fields.Raw(description="Latest customer snapshot"),
        "inventoryData": fields.Raw(description="Latest inventory snapshot"),
        "idempotencyKey": fields.String(description="SHA-256 hash of merged payload"),
        "mergedAt": fields.String(description="ISO timestamp when merged"),
        "schemaVersion": fields.String(description="Schema version"),
    },
)

status_model = api.model(
    "ConsumerStatus",
    {
        "connected": fields.Boolean(description="Whether consumer is connected to RabbitMQ"),
        "hasCustomerData": fields.Boolean(description="Whether customer snapshot exists"),
        "hasInventoryData": fields.Boolean(description="Whether inventory snapshot exists"),
        "lastCustomerTag": fields.Integer(description="Last processed customer message tag", allow_null=True),
        "lastInventoryTag": fields.Integer(description="Last processed inventory message tag", allow_null=True),
        "idempotencyCacheSize": fields.Integer(description="Number of keys in idempotency cache"),
    },
)


@ns.route("/status")
@ns.doc(
    params={
        "X-Fields": {
            "description": "Optional fields mask. Example: connected,hasCustomerData,hasInventoryData,idempotencyCacheSize",
            "in": "header",
            "example": "connected,hasCustomerData,idempotencyCacheSize",
        }
    }
)
class ConsumerStatus(Resource):
    """Get consumer status and health."""

    @ns.marshal_with(status_model)
    def get(self) -> Dict[str, Any]:
        """Return consumer status."""
        if _consumer_instance is None:
            return {"error": "Consumer not initialized"}, 503

        store = _consumer_instance.store
        return {
            "connected": _consumer_instance.connection is not None and not _consumer_instance._closing,
            "hasCustomerData": store.latest_customer_snapshot is not None,
            "hasInventoryData": store.latest_inventory_snapshot is not None,
            "lastCustomerTag": store.last_customer_tag,
            "lastInventoryTag": store.last_inventory_tag,
            "idempotencyCacheSize": len(store.sent_keys),
        }


@ns.route("/latest-merged")
@ns.doc(
    params={
        "X-Fields": {
            "description": "Optional fields mask. Example: customerData,inventoryData,idempotencyKey,mergedAt",
            "in": "header",
            "example": "customerData,inventoryData,idempotencyKey",
        }
    }
)
class LatestMerged(Resource):
    """Get the latest merged payload (if available)."""

    @ns.marshal_with(merged_payload_model)
    def get(self) -> Dict[str, Any]:
        """Return the latest merged payload."""
        if _consumer_instance is None:
            return {"error": "Consumer not initialized"}, 503

        store = _consumer_instance.store
        if store.latest_customer_snapshot is None or store.latest_inventory_snapshot is None:
            return {"error": "Both customer and inventory snapshots required for merge"}, 404

        # Reconstruct the merged payload (same logic as in consumer.py)
        from consumer import stable_json_dumps, idempotency_key
        import time

        merged = {
            "customerData": store.latest_customer_snapshot,
            "inventoryData": store.latest_inventory_snapshot,
            "schemaVersion": "1.0",
            "mergedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        merged["idempotencyKey"] = idempotency_key(merged)

        return merged


@ns.route("/customer-snapshot")
class CustomerSnapshot(Resource):
    """Get the latest customer snapshot."""

    def get(self) -> Dict[str, Any]:
        """Return the latest customer snapshot."""
        if _consumer_instance is None:
            return {"error": "Consumer not initialized"}, 503

        store = _consumer_instance.store
        if store.latest_customer_snapshot is None:
            return {"error": "No customer snapshot available"}, 404

        snapshot = store.latest_customer_snapshot
        # Return customers ordered by most recent first (descending createdAt)
        if isinstance(snapshot, dict) and isinstance(snapshot.get("customers"), list):
            customers = snapshot["customers"]
            sorted_customers = sorted(
                customers,
                key=lambda c: c.get("createdAt", "") or "",
                reverse=True,
            )
            # avoid mutating the stored snapshot; shallow copy is enough here
            snapshot = dict(snapshot)
            snapshot["customers"] = sorted_customers

        return snapshot


@ns.route("/inventory-snapshot")
class InventorySnapshot(Resource):
    """Get the latest inventory snapshot."""

    def get(self) -> Dict[str, Any]:
        """Return the latest inventory snapshot."""
        if _consumer_instance is None:
            return {"error": "Consumer not initialized"}, 503

        store = _consumer_instance.store
        if store.latest_inventory_snapshot is None:
            return {"error": "No inventory snapshot available"}, 404

        return store.latest_inventory_snapshot


@ns.route("/idempotency-info")
class IdempotencyInfo(Resource):
    """Get idempotency cache info (for testing idempotency)."""

    def get(self) -> Dict[str, Any]:
        """
        Return idempotency cache size and TTL.

        Use this to verify idempotency: after processing messages, call this endpoint;
        idempotencyCacheSize increases when new merged payloads are sent. When the same
        payload is processed again (e.g. duplicate message), the consumer logs
        "Idempotency hit; skipping send" and the cache size stays the same (key already present).
        """
        if _consumer_instance is None:
            return {"error": "Consumer not initialized"}, 503

        store = _consumer_instance.store
        return {
            "idempotencyCacheSize": len(store.sent_keys),
            "idempotencyTtlSeconds": _consumer_instance.idempotency_ttl_seconds,
            "hint": "Watch consumer logs for 'Idempotency hit; skipping send' when same payload is processed twice.",
        }


def run_api_server(port: int = 5001) -> None:
    """
    Run the Flask API server in a separate thread.
    
    Default port is 5001 to avoid conflicts with macOS AirPlay Receiver (port 5000).
    """
    import socket
    
    # Check if port is available
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(('0.0.0.0', port))
        sock.close()
    except OSError:
        log.error("Port %s is already in use. Try setting API_PORT environment variable to a different port.", port)
        log.error("Example: export API_PORT=5002")
        return
    
    log.info("Starting Flask API server on port %s", port)
    log.info("Swagger UI: http://localhost:%s/swagger-ui/", port)
    try:
        app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False, threaded=True)
    except Exception as exc:
        log.error("Flask API server failed to start: %s", exc)
