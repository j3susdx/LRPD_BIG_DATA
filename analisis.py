from kafka import KafkaConsumer
import json
import pandas as pd
import os

print(" MOTOR DE ANALISIS: ESCUCHANDO KAFKA ")
print("Capturando datos... Presiona Ctrl + C para detener y guardar el Excel.")

consumer = KafkaConsumer(
    'tiktok_event_stream',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)
datos_procesados = []
try:
    for mensaje in consumer:
        evento = mensaje.value
        
        # --- LÓGICA DE LIMPIEZA (ETL) ---
        # 1. Filtramos el "Ruido" (Videos vistos menos de 3 segundos no cuentan como interés real)
        if evento['tiempo_visto'] > 3:
            evento['status'] = 'Valido'
            
            # 2. Calculamos un "Score de Engagement" para tus KPIs
            score = 1
            if evento['accion'] == 'view_complete': score += 3
            if evento['accion'] == 'like': score += 5
            if evento['accion'] == 'comment': score += 8
            if evento['accion'] == 'share': score += 10
            evento['engagement_score'] = score
        else:
            evento['status'] = 'Ruido'
            evento['engagement_score'] = 0
        print(f"PROCESADO: {evento['categoria']} | País: {evento['pais']} | Score: {evento['engagement_score']}")
        datos_procesados.append(evento)

except KeyboardInterrupt:
    print("\n\n--- 💾 GUARDANDO DATASET PARA POWER BI ---")
    df = pd.DataFrame(datos_procesados)
    
    # Guardamos en CSV
    nombre_archivo = 'dataset_tiktok_final.csv'
    df.to_csv(nombre_archivo, index=False)
    print(f"¡Listo! Archivo '{nombre_archivo}' generado con {len(df)} registros.")