import os
import uuid
from locust import HttpUser, between, task


class PaymentServiceUser(HttpUser):
    """Simulates authenticated learners interacting with Nocturnlearn Payment API."""

    wait_time = between(0.5, 1.5)

    def on_start(self):
        self.user_id = str(uuid.uuid4())
        self.token = os.getenv("LOCUST_JWT", "").strip()
        if not self.token:
            with self.client.post(
                "/api/v1/dev/token",
                json={"user_id": self.user_id},
                name="POST /api/v1/dev/token",
                catch_response=True,
            ) as resp:
                if resp.status_code == 200:
                    self.token = resp.json().get("token", "")
                else:
                    resp.failure(f"Failed to obtain dev JWT: {resp.status_code} {resp.text}")

    def _auth_headers(self):
        return {"Authorization": f"Bearer {self.token}"}

    @task(2)
    def health_check(self):
        self.client.get("/api/v1/health", name="GET /api/v1/health")

    @task(1)
    def protocol_check(self):
        self.client.get("/api/v1/protocol", name="GET /api/v1/protocol")

    @task(2)
    def list_payments(self):
        if not self.token:
            return
        self.client.get(
            "/api/v1/payments",
            headers=self._auth_headers(),
            name="GET /api/v1/payments",
        )

    @task(3)
    def payment_crud_lifecycle(self):
        if not self.token:
            return

        course_id = str(uuid.uuid4())
        payload = {
            "course_id": course_id,
            "amount": 150000,
            "currency": "IDR",
            "payment_method": "qris",
        }

        tx_id = None
        with self.client.post(
            "/api/v1/payments/initiate",
            json=payload,
            headers=self._auth_headers(),
            name="POST /api/v1/payments/initiate",
            catch_response=True,
        ) as resp:
            if resp.status_code == 201:
                tx_id = resp.json().get("transaction_id")
            else:
                resp.failure(f"Initiate failed: {resp.status_code} {resp.text}")
                return

        if not tx_id:
            return

        self.client.get(
            f"/api/v1/payments/{tx_id}/verify",
            headers=self._auth_headers(),
            name="GET /api/v1/payments/{id}/verify",
        )

        self.client.patch(
            f"/api/v1/payments/{tx_id}",
            json={"payment_method": "va"},
            headers=self._auth_headers(),
            name="PATCH /api/v1/payments/{id}",
        )

        self.client.delete(
            f"/api/v1/payments/{tx_id}",
            headers=self._auth_headers(),
            name="DELETE /api/v1/payments/{id}",
        )
