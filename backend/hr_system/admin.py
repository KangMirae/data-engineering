# backend/hr_system/admin.py
"""
Django Admin registration for HR models (django-unfold, JSONForm for JSONField buckets).

Business rules: passport must remain stable; JSON edits use the same Pydantic validation as the pipeline
(see ``EmployeeAdminForm``).
"""
from math import ceil

from django.contrib import admin, messages
from django.db import models
from django.utils import timezone
from django.db.models.fields import CharField
from django.db.models.fields.json import KeyTextTransform
from django.db.models.functions import Coalesce
from django.http import HttpResponseRedirect
from django.template.response import TemplateResponse
from django.urls import path, reverse
from django.utils.translation import gettext_lazy as _
from django_jsonform.widgets import JSONFormWidget
from unfold.admin import ModelAdmin

from .forms import EmployeeAdminForm
from . import json_schemas as hr_json_schemas
from .models import DataConflict, Employee
from .reprocessing import MAX_REPROCESS_BATCH_SIZE, OrphanReprocessingService
from pipeline.storage_mongo import MongoStorage


def _normalize_orphan_sort(sort_by: str, sort_dir: str) -> tuple[str, str]:
    allowed = {
        "created_at",
        "retry_count",
        "domain",
        "orphan_reason",
        "orphan_type",
    }
    field = sort_by if sort_by in allowed else "created_at"
    direction = "desc" if sort_dir == "desc" else "asc"
    return field, direction


@admin.register(Employee)
class EmployeeAdmin(ModelAdmin):
    form = EmployeeAdminForm
    change_list_template = "admin/hr_system/employee/change_list.html"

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

    def get_urls(self):
        urls = super().get_urls()
        custom = [
            path(
                "orphan-reprocessing/",
                self.admin_site.admin_view(self.orphan_reprocessing_view),
                name="hr_system_employee_orphan_reprocessing",
            ),
        ]
        return custom + urls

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

    def orphan_reprocessing_view(self, request):
        service = OrphanReprocessingService()
        orphan_reason = (request.GET.get("orphan_reason") or request.POST.get("orphan_reason") or "").strip()
        domain = (request.GET.get("domain") or request.POST.get("domain") or "").strip()
        created_from = (request.GET.get("created_from") or request.POST.get("created_from") or "").strip()
        created_to = (request.GET.get("created_to") or request.POST.get("created_to") or "").strip()
        sort_by = (request.GET.get("sort_by") or request.POST.get("sort_by") or "created_at").strip()
        sort_dir = (request.GET.get("sort_dir") or request.POST.get("sort_dir") or "asc").strip()
        sort_by, sort_dir = _normalize_orphan_sort(sort_by, sort_dir)
        page_raw = (request.GET.get("page") or request.POST.get("page") or "1").strip()
        try:
            page = max(1, int(page_raw))
        except ValueError:
            page = 1
        page_size = 100

        if request.method == "POST":
            action = (request.POST.get("action") or "").strip()
            if action == "selected":
                mongo_ids = [x for x in request.POST.getlist("mongo_ids") if x.strip()]
                if mongo_ids:
                    s = service.reprocess_selected(mongo_ids)
                    self.message_user(
                        request,
                        (
                            "Reprocess selected finished — "
                            f"selected={s.selected_count}, matched={s.matched_count}, pending={s.pending_count}, "
                            f"orphan={s.orphan_count}, failed={s.failed_count}, conflict={s.conflict_count}, "
                            f"skipped={s.skipped_count}"
                        ),
                    )
                else:
                    self.message_user(request, "No orphan rows selected.", level=messages.WARNING)
            elif action == "filtered":
                try:
                    s = service.reprocess_filtered(
                        orphan_reason=orphan_reason or None,
                        domain=domain or None,
                        created_from=created_from or None,
                        created_to=created_to or None,
                        limit=MAX_REPROCESS_BATCH_SIZE,
                    )
                    self.message_user(
                        request,
                        (
                            "Reprocess filtered finished — "
                            f"selected={s.selected_count}, matched={s.matched_count}, pending={s.pending_count}, "
                            f"orphan={s.orphan_count}, failed={s.failed_count}, conflict={s.conflict_count}, "
                            f"skipped={s.skipped_count}"
                        ),
                    )
                except ValueError as e:
                    self.message_user(request, str(e), level=messages.WARNING)
            base = reverse("admin:hr_system_employee_orphan_reprocessing")
            q = []
            if orphan_reason:
                q.append(f"orphan_reason={orphan_reason}")
            if domain:
                q.append(f"domain={domain}")
            if created_from:
                q.append(f"created_from={created_from}")
            if created_to:
                q.append(f"created_to={created_to}")
            if sort_by:
                q.append(f"sort_by={sort_by}")
            if sort_dir:
                q.append(f"sort_dir={sort_dir}")
            if page > 1:
                q.append(f"page={page}")
            return HttpResponseRedirect(base + (("?" + "&".join(q)) if q else ""))

        total_orphans = service.count_orphans(
            orphan_reason=orphan_reason or None,
            domain=domain or None,
            created_from=created_from or None,
            created_to=created_to or None,
        )
        total_pages = max(1, ceil(total_orphans / page_size)) if total_orphans else 1
        page = min(page, total_pages)
        offset = (page - 1) * page_size
        rows = service.list_orphans(
            orphan_reason=orphan_reason or None,
            domain=domain or None,
            created_from=created_from or None,
            created_to=created_to or None,
            limit=page_size,
            offset=offset,
            sort_by=sort_by,
            sort_dir=sort_dir,
        )
        # Show page number buttons in groups of 10 for easier navigation.
        page_group_start = ((page - 1) // 10) * 10 + 1
        page_group_end = min(total_pages, page_group_start + 9)
        page_numbers = list(range(page_group_start, page_group_end + 1))
        context = {
            **self.admin_site.each_context(request),
            "opts": self.model._meta,
            "title": "Orphan reprocessing (Mongo source)",
            "orphans": rows,
            "orphan_count": len(rows),
            "total_orphans": total_orphans,
            "orphan_reason": orphan_reason,
            "domain_filter": domain,
            "created_from": created_from,
            "created_to": created_to,
            "sort_by": sort_by,
            "sort_dir": sort_dir,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "has_prev": page > 1,
            "has_next": page < total_pages,
            "prev_page": page - 1,
            "next_page": page + 1,
            "page_numbers": page_numbers,
        }
        return TemplateResponse(
            request,
            "admin/hr_system/employee/orphan_reprocessing.html",
            context,
        )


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
    actions = ("approve_selected", "ignore_selected")

    def _mark_employee_conflict_flag(self, employee: Employee) -> None:
        still_pending = DataConflict.objects.filter(employee=employee, status="pending").exists()
        if employee.has_pending_conflicts == still_pending:
            return
        employee.has_pending_conflicts = still_pending
        employee.save(update_fields=["has_pending_conflicts", "updated_at"])

    def _append_resolution_history(self, obj: DataConflict, action: str, user_name: str) -> None:
        history = list(obj.resolution_history or [])
        history.append(
            {
                "action": action,
                "resolved_by": user_name,
                "resolved_at": timezone.now().isoformat(),
                "old_value": obj.old_value,
                "new_value": obj.new_value,
            }
        )
        obj.resolution_history = history

    @admin.action(description="Approve selected conflicts")
    def approve_selected(self, request, queryset):
        mongo = MongoStorage()
        updated = 0
        for obj in queryset.select_related("employee"):
            if obj.status != "pending":
                continue
            employee = obj.employee
            if obj.field_name in {"iban", "salary"} and obj.new_value is not None:
                bank = dict(employee.bank_data or {})
                bank[obj.field_name] = obj.new_value
                employee.bank_data = bank
                employee.save(update_fields=["bank_data", "updated_at"])
            obj.status = "approved"
            obj.resolution = "approved"
            obj.resolved_by = request.user.get_username() or "admin"
            obj.resolved_at = timezone.now()
            self._append_resolution_history(obj, "approved", obj.resolved_by)
            obj.save(
                update_fields=[
                    "status",
                    "resolution",
                    "resolved_by",
                    "resolved_at",
                    "resolution_history",
                ]
            )
            self._mark_employee_conflict_flag(employee)
            if obj.source_mongo_id:
                mongo.update_processing(
                    obj.source_mongo_id,
                    processing_status="conflict_resolved",
                )
            updated += 1
        self.message_user(request, f"Approved conflicts: {updated}")

    @admin.action(description="Ignore selected conflicts")
    def ignore_selected(self, request, queryset):
        mongo = MongoStorage()
        updated = 0
        for obj in queryset.select_related("employee"):
            if obj.status != "pending":
                continue
            obj.status = "ignored"
            obj.resolution = "ignored"
            obj.resolved_by = request.user.get_username() or "admin"
            obj.resolved_at = timezone.now()
            self._append_resolution_history(obj, "ignored", obj.resolved_by)
            obj.save(
                update_fields=[
                    "status",
                    "resolution",
                    "resolved_by",
                    "resolved_at",
                    "resolution_history",
                ]
            )
            self._mark_employee_conflict_flag(obj.employee)
            if obj.source_mongo_id:
                mongo.update_processing(
                    obj.source_mongo_id,
                    processing_status="conflict_resolved",
                )
            updated += 1
        self.message_user(request, f"Ignored conflicts: {updated}")
