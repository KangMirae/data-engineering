from django.db import models

class EntityState(models.Model):
    """
    Model to store the unified state of an entity.
    Combines relational fields with JSON blocks for a hybrid schema.
    """
    # Primary identity anchor (SQL)
    passport = models.CharField(max_length=50, unique=True, primary_key=True)
    last_updated = models.DateTimeField(auto_now=True)
    
    # Domain specific data (Hybrid/JSON)
    # These fields store the accumulated fragments from Redis
    personal_data = models.JSONField(default=dict)
    location_data = models.JSONField(default=dict)
    professional_data = models.JSONField(default=dict)
    bank_data = models.JSONField(default=dict)
    net_data = models.JSONField(default=dict)
    
    # Status flags
    is_complete = models.BooleanField(default=False)

    class Meta:
        db_table = 'entity_states'

    def __str__(self):
        return f"Entity: {self.passport} (Complete: {self.is_complete})"