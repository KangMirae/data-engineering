from django_filters.rest_framework import DjangoFilterBackend
from rest_framework import viewsets
from rest_framework.filters import OrderingFilter

from .filters import DataConflictFilter, EmployeeFilter
from .models import DataConflict, Employee
from .serializers import MaskedDataConflictSerializer, MaskedEmployeeSerializer


class EmployeeViewSet(viewsets.ReadOnlyModelViewSet):
    """
    Processed unified employees (masked). Query: ?has_pending_conflicts=true|false
    """

    queryset = Employee.objects.all().order_by("-updated_at")
    serializer_class = MaskedEmployeeSerializer
    filter_backends = [DjangoFilterBackend, OrderingFilter]
    filterset_class = EmployeeFilter
    ordering_fields = ("updated_at", "created_at", "id", "has_pending_conflicts")
    ordering = ("-updated_at",)


class DataConflictViewSet(viewsets.ReadOnlyModelViewSet):
    """Pending / historical sensitive-field conflicts (masked values)."""

    queryset = DataConflict.objects.select_related("employee").all().order_by("-created_at")
    serializer_class = MaskedDataConflictSerializer
    filter_backends = [DjangoFilterBackend, OrderingFilter]
    filterset_class = DataConflictFilter
    ordering_fields = ("created_at", "id", "status")
    ordering = ("-created_at",)
