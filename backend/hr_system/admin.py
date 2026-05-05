from django.contrib import admin

from core.utils import mask_passport

from .models import DataConflict, Employee


@admin.register(Employee)
class EmployeeAdmin(admin.ModelAdmin):
    list_display = (
        "masked_passport",
        "display_fullname",
        "get_city",
        "is_complete_icon",
        "has_pending_conflicts",
    )

    fieldsets = (
        (
            "Identity",
            {
                "fields": (
                    "passport",
                    "fullname",
                    "normalized_fullname",
                    "normalized_address",
                    "has_pending_conflicts",
                ),
            },
        ),
        (
            "Domains (JSONB)",
            {
                "fields": (
                    "personal_data",
                    "location_data",
                    "professional_data",
                    "bank_data",
                    "net_data",
                    "unmapped_data",
                ),
                "classes": ("collapse",),
            },
        ),
        (
            "Provenance",
            {
                "fields": ("source_ids", "source_timestamps"),
                "classes": ("collapse",),
            },
        ),
    )

    @admin.display(description="Passport")
    def masked_passport(self, obj):
        return mask_passport(obj.passport) or "—"

    @admin.display(description="Full name")
    def display_fullname(self, obj):
        if obj.fullname:
            return obj.fullname
        return obj.location_data.get("fullname") or "—"

    @admin.display(description="City")
    def get_city(self, obj):
        return obj.location_data.get("city", "—")

    @admin.display(description="Domains complete", boolean=True)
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
class DataConflictAdmin(admin.ModelAdmin):
    list_display = (
        "id",
        "employee",
        "field_name",
        "status",
        "source_mongo_id",
        "created_at",
    )
    list_filter = ("status", "field_name")
    readonly_fields = (
        "field_name",
        "old_value",
        "new_value",
        "source_mongo_id",
        "source_domain",
        "created_at",
    )
