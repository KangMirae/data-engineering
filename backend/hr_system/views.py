from django.contrib.auth.decorators import login_required
from django.shortcuts import render

from .masking import employee_to_safe_dict
from .models import Employee


@login_required
def dashboard(request):
    """HR overview: masked employee rows (no raw PII in template context)."""
    qs = Employee.objects.all().order_by("-updated_at")[:200]
    employees = [employee_to_safe_dict(e) for e in qs]
    pending_conflicts = sum(1 for e in employees if e.get("has_pending_conflicts"))
    return render(
        request,
        "hr_system/dashboard.html",
        {
            "employees": employees,
            "employee_count": len(employees),
            "pending_conflicts": pending_conflicts,
        },
    )
