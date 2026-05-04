from django.contrib import admin
from .models import Employee

@admin.register(Employee)
class EmployeeAdmin(admin.ModelAdmin):
    # Columns to display in the main list view
    list_display = ('masked_passport', 'get_fullname', 'get_city', 'is_complete_icon')
    
    # Detail view organization using Fieldsets
    fieldsets = (
        ('Identity & Security', {
            'fields': ('passport',),
            'description': 'Sensitive identity data is automatically masked in public views.'
        }),
        ('Core Domains (JSONB Data)', {
            # Verified field names according to project requirements
            'fields': ('personal_data', 'location_data', 'professional_data', 'bank_data', 'net_data'),
            'classes': ('collapse',), # Makes the section collapsible
        }),
    )

    @admin.display(description='Passport')
    def masked_passport(self, obj):
        """Returns the masked version of the passport"""
        if obj.passport:
            return f"{obj.passport[:3]}****"
        return "-----"

    @admin.display(description='Full Name')
    def get_fullname(self, obj):
        """Retrieves fullname from the personal_data JSON field[cite: 3]"""
        # We use .get() to avoid errors if the key doesn't exist yet
        return obj.personal_data.get('fullname', 'N/A')

    @admin.display(description='City')
    def get_city(self, obj):
        """Retrieves city from the location_data JSON field[cite: 3]"""
        return obj.location_data.get('city', 'N/A')

    @admin.display(description='Status', boolean=True)
    def is_complete_icon(self, obj):
        """
        Visual indicator (icon) that checks if all 5 domains are populated
        True = Green Check / False = Red X
        """
        domains = [
            obj.personal_data, 
            obj.location_data, 
            obj.professional_data, 
            obj.bank_data, 
            obj.net_data
        ]
        # Returns True only if all dictionaries are not empty
        return all(bool(d) for d in domains)