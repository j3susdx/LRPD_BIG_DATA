from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime

# Conexión al servidor Kafka 
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
print("INICIANDO SIMULADOR DE TIKTOK ")
print("Generando interacciones de usuarios en tiempo real...")

def generar_evento():
    categorias = ['Comedia', 'Educación', 'Baile', 'Noticias', 'Deportes', 'Mascotas']
    acciones = ['like', 'share', 'skip', 'view_complete', 'comment']
    return {
        "usuario_id": random.randint(10000, 99999),
        "video_id": f"vid_{random.randint(1, 500)}",
        "categoria": random.choice(categorias),
        "accion": random.choice(acciones),
        "duracion_video": 60,
        "tiempo_visto": round(random.uniform(0.5, 60.0), 2),
        "pais": random.choice(['Peru', 'Mexico', 'Colombia', 'Argentina', 'Chile']),
        "timestamp": datetime.now().isoformat()
    }
try:
    while True:
        evento = generar_evento()
        # Imprimimos en pantalla para la CAPTURA DEL CAPÍTULO 4
        print(f"[{evento['timestamp']}] Usuario {evento['usuario_id']} -> {evento['accion']} en {evento['categoria']}")
        # Enviamos el dato al "túnel" de Kafka
        producer.send('tiktok_event_stream', value=evento)
        # Velocidad de generación (0.2 = muy rápido, para generar muchos datos)
        time.sleep(0.2) 
except KeyboardInterrupt:
    print("\nSimulación detenida.")