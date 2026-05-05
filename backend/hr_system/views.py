from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.http import HttpResponseForbidden
from django.shortcuts import redirect
from django.shortcuts import render

from .masking import employee_to_safe_dict
from .models import Employee
from .reprocessing import MAX_REPROCESS_BATCH_SIZE, OrphanReprocessingService


@login_required
def dashboard(request):
    """HR overview: masked employee rows (no raw PII in template context)."""
    service = OrphanReprocessingService()
    orphan_reason = (request.GET.get("orphan_reason") or "").strip()
    domain = (request.GET.get("domain") or "").strip()
    created_from = (request.GET.get("created_from") or "").strip()
    created_to = (request.GET.get("created_to") or "").strip()

    qs = Employee.objects.all().order_by("-updated_at")[:200]
    employees = [employee_to_safe_dict(e) for e in qs]
    pending_conflicts = sum(1 for e in employees if e.get("has_pending_conflicts"))
    orphans = service.list_orphans(
        orphan_reason=orphan_reason,
        domain=domain,
        created_from=created_from,
        created_to=created_to,
        limit=200,
    )
    return render(
        request,
        "hr_system/dashboard.html",
        {
            "employees": employees,
            "employee_count": len(employees),
            "pending_conflicts": pending_conflicts,
            "orphans": orphans,
            "orphan_count": len(orphans),
            "orphan_reason": orphan_reason,
            "domain_filter": domain,
            "created_from": created_from,
            "created_to": created_to,
        },
    )


@login_required
def reprocess_orphans_selected(request):
    if request.method != "POST":
        return redirect("hr-dashboard")
    if not request.user.is_staff:
        return HttpResponseForbidden("Staff only")
    mongo_ids = [v for v in request.POST.getlist("mongo_ids") if v.strip()]
    if not mongo_ids:
        messages.warning(request, "No orphan rows selected.")
        return redirect("hr-dashboard")
    service = OrphanReprocessingService()
    summary = service.reprocess_selected(mongo_ids)
    messages.success(
        request,
        (
            "Reprocess selected finished — "
            f"selected={summary.selected_count}, matched={summary.matched_count}, "
            f"pending={summary.pending_count}, orphan={summary.orphan_count}, "
            f"failed={summary.failed_count}, conflict={summary.conflict_count}, "
            f"skipped={summary.skipped_count}"
        ),
    )
    return redirect("hr-dashboard")


@login_required
def reprocess_orphans_filtered(request):
    if request.method != "POST":
        return redirect("hr-dashboard")
    if not request.user.is_staff:
        return HttpResponseForbidden("Staff only")
    orphan_reason = (request.POST.get("orphan_reason") or "").strip()
    domain = (request.POST.get("domain") or "").strip()
    created_from = (request.POST.get("created_from") or "").strip()
    created_to = (request.POST.get("created_to") or "").strip()
    service = OrphanReprocessingService()
    try:
        summary = service.reprocess_filtered(
            orphan_reason=orphan_reason,
            domain=domain,
            created_from=created_from,
            created_to=created_to,
            limit=MAX_REPROCESS_BATCH_SIZE,
        )
    except ValueError as e:
        messages.warning(request, str(e))
        return redirect("hr-dashboard")
    messages.success(
        request,
        (
            "Reprocess filtered finished — "
            f"selected={summary.selected_count}, matched={summary.matched_count}, "
            f"pending={summary.pending_count}, orphan={summary.orphan_count}, "
            f"failed={summary.failed_count}, conflict={summary.conflict_count}, "
            f"skipped={summary.skipped_count}"
        ),
    )
    q = []
    if orphan_reason:
        q.append(f"orphan_reason={orphan_reason}")
    if domain:
        q.append(f"domain={domain}")
    if created_from:
        q.append(f"created_from={created_from}")
    if created_to:
        q.append(f"created_to={created_to}")
    return redirect("/?" + "&".join(q) if q else "/")
