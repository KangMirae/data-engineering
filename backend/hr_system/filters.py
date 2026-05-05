import django_filters

from .models import DataConflict, Employee


class EmployeeFilter(django_filters.FilterSet):
    has_pending_conflicts = django_filters.BooleanFilter()

    class Meta:
        model = Employee
        fields = ["has_pending_conflicts"]


class DataConflictFilter(django_filters.FilterSet):
    status = django_filters.CharFilter(lookup_expr="iexact")
    field_name = django_filters.CharFilter(lookup_expr="iexact")
    employee = django_filters.NumberFilter(field_name="employee_id")

    class Meta:
        model = DataConflict
        fields = ["status", "field_name", "employee"]
