# Generated manually — align employees with DataProcessingPrinciples

from django.db import migrations, models


def forwards_clear_invalid_passports(apps, schema_editor):
    Employee = apps.get_model("hr_system", "Employee")
    Employee.objects.filter(passport__isnull=True).delete()
    Employee.objects.filter(passport="").delete()


class Migration(migrations.Migration):

    dependencies = [
        ("hr_system", "0001_initial"),
    ]

    operations = [
        migrations.RunPython(forwards_clear_invalid_passports, migrations.RunPython.noop),
        migrations.RemoveField(
            model_name="employee",
            name="current_address",
        ),
        migrations.AddField(
            model_name="employee",
            name="has_pending_conflicts",
            field=models.BooleanField(default=False),
        ),
        migrations.AddField(
            model_name="employee",
            name="normalized_address",
            field=models.CharField(
                blank=True,
                db_index=True,
                help_text="Normalized address for exact-match bridge lookups",
                max_length=300,
                null=True,
            ),
        ),
        migrations.AddField(
            model_name="employee",
            name="normalized_fullname",
            field=models.CharField(
                blank=True,
                db_index=True,
                help_text="Normalized fullname for exact-match bridge lookups",
                max_length=200,
                null=True,
            ),
        ),
        migrations.AddField(
            model_name="employee",
            name="source_ids",
            field=models.JSONField(blank=True, default=list),
        ),
        migrations.AddField(
            model_name="employee",
            name="source_timestamps",
            field=models.JSONField(blank=True, default=dict),
        ),
        migrations.AlterField(
            model_name="employee",
            name="fullname",
            field=models.CharField(
                blank=True,
                help_text="Display / bridge full name (not unique)",
                max_length=200,
                null=True,
            ),
        ),
        migrations.AlterField(
            model_name="employee",
            name="passport",
            field=models.CharField(
                db_index=True,
                help_text="Master identity key (normalized upstream)",
                max_length=50,
                unique=True,
            ),
        ),
    ]
