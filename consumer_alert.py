
from kafka import KafkaProducer, KafkaConsumer
import json

Anomaly = {
    "gps": {
        "lat": {
            "min_ok": 36.72,
            "max_ok": 36.94
        },
        "long": {
            "min_ok": 10.09,
            "max_ok": 10.35
        }
    },
    "speed": {"min_ok": 0, "max_ok": 80},
    "battery": {"min_ok": 40, "max_ok": 100},
    "temp": {"min_ok": 85, "max_ok": 95}
}


def classify(type, value, rules):

    if type == "gps":
        if (
            value["lat"] < rules["gps"]["lat"]["min_ok"]
            or value["lat"] > rules["gps"]["lat"]["max_ok"]
            or value["long"] < rules["gps"]["long"]["min_ok"]
            or value["long"] > rules["gps"]["long"]["max_ok"]
        ):
            return "CRITICAL", "gps"

        return "INFO", "gps"

    else:
        rule = rules[type]

        if value < rule["min_ok"] or value > rule["max_ok"]:
            return "CRITICAL", type

        return "INFO", type


def main():

    consumer = KafkaConsumer(
        "gps",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True
    )

    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    try:
        for record in consumer:

            msg = record.value

            vehicule = msg["vehicleId"]
            gps = msg["gps"]
            speed = msg["speed"]
            temp = msg["temp"]
            battery = msg["battery"]

            niveau_gps = classify("gps", gps, Anomaly)
            niveau_speed = classify("speed", speed, Anomaly)
            niveau_temp = classify("temp", temp, Anomaly)
            niveau_battery = classify("battery", battery, Anomaly)

            print(f"Véhicule : {vehicule}")
            print(f"GPS = {gps} | Niveau : {niveau_gps}")
            print(f"Speed = {speed} | Niveau : {niveau_speed}")
            print(f"Temp = {temp} | Niveau : {niveau_temp}")
            print(f"Battery = {battery} | Niveau : {niveau_battery}")

            msg1 = {
                "vehicleId": vehicule,
                "alertes": {
                    "gps": {
                        "niveau": niveau_gps[0],
                        "type": niveau_gps[1]
                    },
                    "speed": {
                        "niveau": niveau_speed[0],
                        "type": niveau_speed[1]
                    },
                    "temp": {
                        "niveau": niveau_temp[0],
                        "type": niveau_temp[1]
                    },
                    "battery": {
                        "niveau": niveau_battery[0],
                        "type": niveau_battery[1]
                    }
                }
            }

            # Publier uniquement si au moins une anomalie existe
            if any(
                result[0] == "CRITICAL"
                for result in [
                    niveau_gps,
                    niveau_speed,
                    niveau_temp,
                    niveau_battery
                ]
            ):
                producer.send("alert", value=msg1)
                producer.flush()
                print(" Alerte envoyée vers Kafka !")

    except KeyboardInterrupt:
        print("Arrêt du programme")

    finally:
        producer.flush()
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
