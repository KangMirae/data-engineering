# Generated manually — data_conflicts table per DataProcessingPrinciples

import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("hr_system", "0002_principles_employee_schema"),
    ]

    operations = [
        migrations.CreateModel(
            name="DataConflict",
            fields=[
                ("id", models.AutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("field_name", models.CharField(max_length=100)),
                ("old_value", models.TextField(blank=True, null=True)),
                ("new_value", models.TextField(blank=True, null=True)),
                ("source_mongo_id", models.CharField(blank=True, max_length=50, null=True)),
                ("source_domain", models.CharField(blank=True, max_length=50, null=True)),
                ("status", models.CharField(default="pending", max_length=50)),
                ("resolution", models.CharField(blank=True, max_length=50, null=True)),
                ("resolved_by", models.CharField(blank=True, max_length=100, null=True)),
                ("resolved_at", models.DateTimeField(blank=True, null=True)),
                ("resolution_history", models.JSONField(blank=True, default=list)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "employee",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="data_conflicts",
                        to="hr_system.employee",
                    ),
                ),
            ],
            options={
                "db_table": "data_conflicts",
                "ordering": ["-created_at"],
            },
        ),
    ]
