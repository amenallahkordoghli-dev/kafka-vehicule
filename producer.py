from kafka import KafkaProducer
import random
import json
import time
from datetime import datetime,timezone
msg={    
    "gps":{"lat":"20.1424","long":"21.3647"},
    "speed":50,
    "battery":80,
    "temp":40,    
}

def genererMsg(type):
    if(type=="gps"):
        r=random.random()
        if(r<0.7):
            lat= random.uniform(63.72,36.94)
            long=random.uniform(10.09,10.35)
        else:
            lat=random.uniform(36.00,36.71)
            long=random.uniform(10.36,10.50)
        return {"lat":round(lat,6),"long":round(long,6)}
    if(type=="speed"):
        r=random.random()
        if(r<0.8):
            return round(random.uniform(0,80),1)
        else:
            return round(random.uniform(80,140),1)
    if(type=="battery"):
        if random.random()<0.7:
            return round(random.uniform(40,100),1)
        else:
            return round(random.uniform(0,39),1)
    if(type=="temp"):
        if random.random()<0.7:
            return round(random.uniform(20,65),1)
        else:
            return round(random.uniform(100,130),1)
producer=KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode("utf-8")

)
try:
    while(1):
        msg={
            "vehicleId":"V001",
            "gps":genererMsg("gps"),
            "speed":genererMsg("speed"),
            "battery":genererMsg("speed"),
            "temp":genererMsg("temp"),
            "timestamp":datetime.now(timezone.utc).isoformat(),
             
        }
        producer.send("gps",msg)
        time.sleep(1)
except KeyboardInterrupt:
    print("le producer arrêté")
finally:
    producer.flush()
    producer.close() 


           
