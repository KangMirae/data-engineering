# backend/hr_system/forms.py
"""
Admin ModelForm for ``Employee`` — mirrors pipeline validation via ``validate_classified_buckets``.
"""
from __future__ import annotations

import copy
from typing import Any

from django import forms
from django.core.exceptions import ValidationError

from core.domain_buckets import validate_classified_buckets
from core.utils import normalize_sex_mf
from django_jsonform.widgets import JSONFormWidget

from . import json_schemas as hr_json_schemas
from .models import Employee


def _bucket_dict(data: dict[str, Any]) -> dict[str, dict]:
    return {
        "personal_data": (data.get("personal_data") or {})
        if isinstance(data.get("personal_data"), dict)
        else {},
        "location_data": (data.get("location_data") or {})
        if isinstance(data.get("location_data"), dict)
        else {},
        "professional_data": (data.get("professional_data") or {})
        if isinstance(data.get("professional_data"), dict)
        else {},
        "bank_data": (data.get("bank_data") or {}) if isinstance(data.get("bank_data"), dict) else {},
        "net_data": (data.get("net_data") or {}) if isinstance(data.get("net_data"), dict) else {},
    }


class EmployeeAdminForm(forms.ModelForm):
    """Same Pydantic rules as the Kafka pipeline before Redis merge."""

    class Meta:
        model = Employee
        fields = "__all__"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # django-jsonform calls schema(self.instance) when schema is a unary callable.
        for fname in hr_json_schemas.json_bucket_field_names():
            fld = self.fields.get(fname)
            if fld and isinstance(fld.widget, JSONFormWidget):
                fld.widget.instance = self.instance
        if not self.data:
            pd = copy.deepcopy(getattr(self.instance, "personal_data", None) or {})
            if "sex" in pd:
                try:
                    norm = normalize_sex_mf(pd.get("sex"))
                    pd["sex"] = norm if norm is not None else ""
                except ValueError:
                    pd["sex"] = ""
            else:
                pd.setdefault("sex", "")
            self.initial["personal_data"] = pd

    def clean_personal_data(self) -> dict[str, Any]:
        d = self.cleaned_data.get("personal_data") or {}
        if not isinstance(d, dict):
            return {}
        d = copy.deepcopy(d)
        if "sex" in d:
            try:
                norm = normalize_sex_mf(d.get("sex"))
                d["sex"] = norm if norm is not None else None
            except ValueError as e:
                raise ValidationError({"personal_data": f"sex: {e}"}) from e
        return d

    def clean(self) -> dict[str, Any]:
        cleaned = super().clean()
        sid = cleaned.get("source_ids")
        if sid is not None:
            if not isinstance(sid, list):
                raise ValidationError({"source_ids": "Must be a JSON array."})
            for i, x in enumerate(sid):
                if not isinstance(x, str):
                    raise ValidationError(
                        {"source_ids": f"Each entry must be a string (invalid item at index {i})."}
                    )
        st = cleaned.get("source_timestamps")
        if st is not None and not isinstance(st, dict):
            raise ValidationError({"source_timestamps": "Must be a JSON object."})
        um = cleaned.get("unmapped_data")
        if um is not None and not isinstance(um, dict):
            raise ValidationError({"unmapped_data": "Must be a JSON object."})

        buckets = _bucket_dict(cleaned)
        ok, err = validate_classified_buckets(buckets)
        if not ok:
            raise ValidationError(err)
        return cleaned
