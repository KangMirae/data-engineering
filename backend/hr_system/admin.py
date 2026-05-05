# backend/hr_system/admin.py
"""
Django Admin registration for HR models (django-unfold, JSONForm for JSONField buckets).

Business rules: passport must remain stable; JSON edits use the same Pydantic validation as the pipeline
(see ``EmployeeAdminForm``).
"""
from django.contrib import admin
from django.db import models
from django.db.models.fields import CharField
from django.db.models.fields.json import KeyTextTransform
from django.db.models.functions import Coalesce
from django.utils.translation import gettext_lazy as _
from django_jsonform.widgets import JSONFormWidget
from unfold.admin import ModelAdmin

from .forms import EmployeeAdminForm
from . import json_schemas as hr_json_schemas
from .models import DataConflict, Employee


@admin.register(Employee)
class EmployeeAdmin(ModelAdmin):
    form = EmployeeAdminForm

    list_display = (
        "col_passport",
        "display_fullname",
        "get_email",
        "get_city",
        "get_job",
        "get_company",
        "is_complete_icon",
        "has_pending_conflicts",
        "updated_at",
    )
    list_display_links = ("col_passport", "display_fullname")
    list_filter = (
        "has_pending_conflicts",
        ("updated_at", admin.DateFieldListFilter),
    )
    search_fields = ("fullname", "passport", "id")
    ordering = ("-updated_at",)

    fieldsets = (
        (
            _("Identity"),
            {
                "fields": (
                    "passport",
                    "fullname",
                    "has_pending_conflicts",
                    "created_at",
                    "updated_at",
                ),
            },
        ),
        (_("Personal"), {"fields": ("personal_data",), "classes": ("wide",)}),
        (_("Location"), {"fields": ("location_data",), "classes": ("wide",)}),
        (_("Professional"), {"fields": ("professional_data",), "classes": ("wide",)}),
        (_("Bank"), {"fields": ("bank_data",), "classes": ("wide",)}),
        (_("Net"), {"fields": ("net_data",), "classes": ("wide",)}),
        (
            _("Unmapped"),
            {"fields": ("unmapped_data",), "classes": ("collapse", "wide")},
        ),
        (
            _("Provenance"),
            {"fields": ("source_ids", "source_timestamps"), "classes": ("collapse", "wide")},
        ),
    )

    def get_readonly_fields(self, request, obj=None):
        ro = ("created_at", "updated_at")
        if obj is not None:
            return ("passport",) + ro
        return ro

    def has_add_permission(self, request):
        return True

    def formfield_for_dbfield(self, db_field, request, **kwargs):
        # Only domain buckets: jsonform + react-json-form need explicit properties (no bare
        # additionalProperties-only objects). Provenance / unmapped use default JSON editor.
        if isinstance(db_field, models.JSONField):
            schema_by_name = {
                "personal_data": hr_json_schemas.dynamic_domain_schema_factory("personal_data"),
                "location_data": hr_json_schemas.dynamic_domain_schema_factory("location_data"),
                "professional_data": hr_json_schemas.dynamic_domain_schema_factory(
                    "professional_data"
                ),
                "bank_data": hr_json_schemas.dynamic_domain_schema_factory("bank_data"),
                "net_data": hr_json_schemas.dynamic_domain_schema_factory("net_data"),
            }
            if db_field.name in schema_by_name:
                kwargs["widget"] = JSONFormWidget(
                    schema=schema_by_name[db_field.name],
                    validate_on_submit=True,
                )
        return super().formfield_for_dbfield(db_field, request, **kwargs)

    def get_queryset(self, request):
        qs = super().get_queryset(request)
        return qs.annotate(
            _admin_sort_display_name=Coalesce(
                "fullname",
                KeyTextTransform("fullname", "location_data"),
                output_field=CharField(),
            ),
            _admin_sort_city=KeyTextTransform("city", "location_data"),
            _admin_sort_email=KeyTextTransform("email", "personal_data"),
            _admin_sort_job=KeyTextTransform("job", "professional_data"),
            _admin_sort_company=KeyTextTransform("company", "professional_data"),
        )

    @admin.display(description=_("Passport"))
    def col_passport(self, obj):
        return obj.passport or "—"

    @admin.display(description=_("Full name"), ordering="_admin_sort_display_name")
    def display_fullname(self, obj):
        if obj.fullname:
            return obj.fullname
        return (obj.location_data or {}).get("fullname") or "—"

    @admin.display(description=_("Email"), ordering="_admin_sort_email")
    def get_email(self, obj):
        raw = (obj.personal_data or {}).get("email")
        return raw or "—"

    @admin.display(description=_("City"), ordering="_admin_sort_city")
    def get_city(self, obj):
        return (obj.location_data or {}).get("city") or "—"

    @admin.display(description=_("Job"), ordering="_admin_sort_job")
    def get_job(self, obj):
        return (obj.professional_data or {}).get("job") or "—"

    @admin.display(description=_("Company"), ordering="_admin_sort_company")
    def get_company(self, obj):
        return (obj.professional_data or {}).get("company") or "—"

    @admin.display(description=_("Domains complete"), boolean=True)
    def is_complete_icon(self, obj):
        domains = [
            obj.personal_data,
            obj.location_data,
            obj.professional_data,
            obj.bank_data,
            obj.net_data,
        ]
        return all(bool(d) for d in domains)


@admin.register(DataConflict)
class DataConflictAdmin(ModelAdmin):
    list_display = (
        "id",
        "employee",
        "field_name",
        "status",
        "source_mongo_id",
        "created_at",
    )
    list_filter = ("status", "field_name")
    search_fields = ("field_name", "source_mongo_id", "employee__fullname", "employee__passport")
    readonly_fields = (
        "employee",
        "field_name",
        "old_value",
        "new_value",
        "source_mongo_id",
        "source_domain",
        "created_at",
    )
