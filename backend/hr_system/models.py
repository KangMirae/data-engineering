# backend/hr_system/models.py
from django.db import models

class Employee(models.Model):
    """
    Hybrid model for systematizing employee data with a flexible schema.
    Combines fixed columns for identity and JSONB columns for random data.
    """

    # 1. Identity Anchors
    id = models.AutoField(
        primary_key=True
    )  # id: Django automatically creates it as an AutoField (PK)
    passport = models.CharField(
        max_length=100,
        unique=True,
        null=True,
        blank=True,
        db_index=True,
        help_text="Master identifier (Business key)",
    )
    fullname = models.CharField(
        max_length=255,
        null=True,
        blank=True,
        db_index=True,
        help_text="Bridge key for fragment linking",
    )
    current_address = models.CharField(
        max_length=500,
        null=True,
        blank=True,
        db_index=True,
        help_text="Current address for data joining",
    )

    # 2. Domain Buckets (JSONB)
    personal_data = models.JSONField(
        default=dict,
        blank=True,
        help_text="Data: name, last_name, sex, telfnumber, email",
    )
    location_data = models.JSONField(
        default=dict, blank=True, help_text="Data: address, city"
    )
    professional_data = models.JSONField(
        default=dict,
        blank=True,
        help_text="Data: company, company_address, company_telfnumber, company_email, job",
    )
    bank_data = models.JSONField(
        default=dict, blank=True, help_text="Data: IBAN, salary"
    )
    net_data = models.JSONField(default=dict, blank=True, help_text="Data: IPv4")

    # 3. Safety Net
    unmapped_data = models.JSONField(
        default=dict, blank=True, help_text="New fields or unrecognized by the system"
    )

    # 4. Timestamps
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "employees"  # table name in the database
        verbose_name = "Employee"  # human-readable name for the model
        verbose_name_plural = "Employees"  # human-readable plural name for the model
        ordering = ["-updated_at"]  # default ordering by last update

    def __str__(self):
        return self.fullname or self.passport or f"Unknown-{self.id}"
