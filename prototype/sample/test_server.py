import os
import unittest
from unittest.mock import Mock, patch

os.environ["SERVICE_NAME"] = "order-api"
os.environ["OTEL_SDK_DISABLED"] = "true"

import server


class OrderTests(unittest.TestCase):
    def setUp(self):
        self.client = server.create_app("order-api").test_client()

    @patch("server.requests.get")
    def test_valid_order_calls_both_services(self, get):
        inventory = Mock()
        inventory.json.return_value = {"available": 10}
        pricing = Mock()
        pricing.json.return_value = {"price_cents": 1250}
        get.side_effect = [inventory, pricing]
        response = self.client.post("/orders/validate", json={"item": "widget", "quantity": 2})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["total_price_cents"], 2500)
        self.assertTrue(response.json["available"])
        self.assertEqual(get.call_count, 2)

    @patch("server.requests.get")
    def test_rejects_bad_quantity_without_calling_dependencies(self, get):
        response = self.client.post("/orders/validate", json={"item": "widget", "quantity": True})
        self.assertEqual(response.status_code, 400)
        get.assert_not_called()

    @patch("server.requests.get", side_effect=server.requests.Timeout("timeout"))
    def test_dependency_timeout_is_reported(self, get):
        response = self.client.post("/orders/validate", json={"item": "widget", "quantity": 1})
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json["error"], "dependency unavailable")

    def test_services_have_distinct_routes(self):
        inventory = server.create_app("inventory-service").test_client()
        pricing = server.create_app("pricing-service").test_client()
        self.assertEqual(inventory.get("/inventory/widget").json["available"], 10)
        self.assertEqual(pricing.get("/prices/widget").json["price_cents"], 1250)
        self.assertEqual(inventory.get("/inventory/missing").status_code, 404)


if __name__ == "__main__":
    unittest.main()
