"""API access: authenticated staff or shared HR API key (header)."""

from __future__ import annotations

import os

from rest_framework.permissions import BasePermission


class IsHrViewer(BasePermission):
    """
    Allow access if:
    - user is authenticated, or
    - request header X-HR-API-Key matches env HR_API_KEY (non-empty).
    """

    def has_permission(self, request, view) -> bool:
        user = getattr(request, "user", None)
        if user is not None and user.is_authenticated:
            return True
        expected = (os.getenv("HR_API_KEY") or "").strip()
        if not expected:
            return False
        got = (request.headers.get("X-HR-API-Key") or "").strip()
        return got == expected
