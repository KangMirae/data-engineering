from django.urls import path

from . import views

urlpatterns = [
    path("", views.dashboard, name="hr-dashboard"),
    path(
        "reprocess/orphans/selected/",
        views.reprocess_orphans_selected,
        name="hr-reprocess-orphans-selected",
    ),
    path(
        "reprocess/orphans/filtered/",
        views.reprocess_orphans_filtered,
        name="hr-reprocess-orphans-filtered",
    ),
]
