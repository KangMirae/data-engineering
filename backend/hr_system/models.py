# backend/hr_system/models.py
from django.db import models


class Employee(models.Model):
    """
    Hybrid model: passport master key, bridge columns, JSONB domain buckets.
    Aligned with DataProcessingPrinciples / AGENTS.md (employees contract).
    """

    id = models.AutoField(primary_key=True)

    passport = models.CharField(
        max_length=50,
        unique=True,
        db_index=True,
        help_text="Master identity key (normalized upstream)",
    )
    fullname = models.CharField(
        max_length=200,
        null=True,
        blank=True,
        help_text="Display / bridge full name (not unique)",
    )
    normalized_fullname = models.CharField(
        max_length=200,
        null=True,
        blank=True,
        db_index=True,
        help_text="Normalized fullname for exact-match bridge lookups",
    )
    normalized_address = models.CharField(
        max_length=300,
        null=True,
        blank=True,
        db_index=True,
        help_text="Normalized address for exact-match bridge lookups",
    )

    personal_data = models.JSONField(default=dict, blank=True)
    location_data = models.JSONField(default=dict, blank=True)
    professional_data = models.JSONField(default=dict, blank=True)
    bank_data = models.JSONField(default=dict, blank=True)
    net_data = models.JSONField(default=dict, blank=True)
    unmapped_data = models.JSONField(default=dict, blank=True)

    source_ids = models.JSONField(default=list, blank=True)
    source_timestamps = models.JSONField(default=dict, blank=True)
    has_pending_conflicts = models.BooleanField(default=False)

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "employees"
        verbose_name = "Employee"
        verbose_name_plural = "Employees"
        ordering = ["-updated_at"]

    def __str__(self):
        return self.fullname or self.passport or f"Unknown-{self.id}"
