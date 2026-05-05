from rest_framework import serializers

from .masking import conflict_to_safe_dict, employee_to_safe_dict
from .models import DataConflict, Employee


class MaskedEmployeeSerializer(serializers.ModelSerializer):
    """Read-only; representation is fully masked (see masking.employee_to_safe_dict)."""

    class Meta:
        model = Employee
        fields = ("id",)

    def to_representation(self, instance):
        return employee_to_safe_dict(instance)


class MaskedDataConflictSerializer(serializers.ModelSerializer):
    class Meta:
        model = DataConflict
        fields = ("id",)

    def to_representation(self, instance):
        return conflict_to_safe_dict(instance)
