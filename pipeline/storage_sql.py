from core.models import EntityState
from loguru import logger

class SQLStorage:
    """
    Handles the persistence of processed entity states into PostgreSQL.
    """
    
    def save_entity_state(self, serialized_data: dict):
        """
        Takes the serialized state from Redis and saves or updates it in the SQL database.
        """
        passport = serialized_data.get("passport")
        if not passport:
            logger.warning("SQL Storage: No passport found in data, skipping persistence.")
            return

        try:
            # Syncing the Redis accumulated state with PostgreSQL
            obj, created = EntityState.objects.update_or_create(
                passport=passport,
                defaults={
                    "personal_data": serialized_data.get("personal_data", {}),
                    "location_data": serialized_data.get("location_data", {}),
                    "professional_data": serialized_data.get("professional_data", {}),
                    "bank_data": serialized_data.get("bank_data", {}),
                    "net_data": serialized_data.get("net_data", {}),
                    "is_complete": serialized_data.get("is_complete", False),
                }
            )
            
            action = "Created" if created else "Updated"
            logger.info(f"💾 SQL Storage: {action} record for passport {passport}")
            
        except Exception as e:
            logger.error(f"❌ SQL Storage Error for passport {passport}: {e}")