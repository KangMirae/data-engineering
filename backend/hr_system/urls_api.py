from django.urls import include, path
from rest_framework.routers import DefaultRouter

from .viewsets import DataConflictViewSet, EmployeeViewSet

router = DefaultRouter()
router.register(r"employees", EmployeeViewSet, basename="employee")
router.register(r"conflicts", DataConflictViewSet, basename="dataconflict")

urlpatterns = [
    path("", include(router.urls)),
]
