
from kafka import KafkaConsumer
import json


def main():

    consumer = KafkaConsumer(
        "gps",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="gps_consumer",
        enable_auto_commit=True
    )

    try:
        for record in consumer:

            msg = record.value

            print("\nInformation reçue ...")

            vehicule = msg["vehicleId"]
            gps = msg["gps"]
            speed = msg["speed"]
            temp = msg["temp"]

            print(
                f"Le véhicule {vehicule} "
                f"est dans les coordonnées "
                f"Latitude : {gps['lat']} et Longitude : {gps['long']} "
                f"| Vitesse : {speed} km/h "
                f"| Température : {temp} °C"
            )

    except KeyboardInterrupt:
        print("\nConsumer 1 arrêté")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()



