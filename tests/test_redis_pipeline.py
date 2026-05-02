# tests/test_redis_pipeline.py
import json
import time
from loguru import logger
from core.database import get_redis_client
from pipeline.redis_accumulator import RedisAccumulator

def test_full_pipeline_flow():
    logger.info("🚀 Iniciando Test de Integración: Redis Pipeline")
    
    # 1. Limpieza inicial
    redis = get_redis_client()
    redis.flushdb()
    accumulator = RedisAccumulator()

    # --- ESCENARIO 1: El desorden total (Net Data llega primero) ---
    # Este fragmento no tiene pasaporte ni nombre, solo dirección.
    # Debería guardarse en 'pending:addr:...'
    net_fragment = {"address": "Calle Falsa 123", "IPv4": "192.168.1.45"}
    logger.info("📥 Enviando Net Data (sin dueño conocido aún)...")
    res_net = accumulator.process_fragment(net_fragment)
    
    assert res_net is None
    assert redis.exists("pending:addr:Calle Falsa 123")
    logger.success("✅ Net Data guardado en 'pending' correctamente.")

    # --- ESCENARIO 2: Llega la identidad (Personal Data) ---
    # Aquí creamos el puente Nombre -> Pasaporte
    personal_fragment = {
        "passport": "XYZ789", 
        "name": "Bruno", 
        "last_name": "Diaz", # > 3 letras para que cree fullname
        "sex": "M"
    }
    logger.info("📥 Enviando Personal Data (crea puente Name -> Pass)...")
    res_pers = accumulator.process_fragment(personal_fragment)
    
    assert res_pers == "XYZ789"
    logger.success("✅ Puente Name -> Pass creado.")

    # --- ESCENARIO 3: Llega el puente final (Location) ---
    # Este fragmento une Dirección -> Nombre. 
    # Al llegar, debería disparar el reintento del Net Data del Escenario 1.
    location_fragment = {
        "fullname": "Bruno Diaz", 
        "address": "Calle Falsa 123", 
        "city": "Gotham"
    }
    logger.info("📥 Enviando Location Data (disparando reintentos)...")
    res_loc = accumulator.process_fragment(location_fragment)

    assert res_loc == "XYZ789"
    # Verificamos que el pending de la dirección ya no existe (se procesó)
    assert not redis.exists("pending:addr:Calle Falsa 123")
    logger.success("✅ Reintento automático completado con éxito.")

    # --- ESCENARIO 4: Verificación de Serialización ---
    final_state = accumulator.get_serialized_state("XYZ789")
    
    assert final_state["is_complete"] is False # Faltan dominios (Bank, Professional)
    assert final_state["net_data"]["IPv4"] == "192.168.1.45"
    assert final_state["location_data"]["city"] == "Gotham"
    
    print("\n" + "="*50)
    print("🏆 RESULTADO DEL TEST: EXITOSO")
    print(f"ID: {final_state['passport']}")
    print(f"Campos recuperados: {list(final_state.keys())}")
    print("="*50)

if __name__ == "__main__":
    try:
        test_full_pipeline_flow()
    except Exception as e:
        logger.error(f"❌ El test falló: {e}")