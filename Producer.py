from confluent_kafka import Producer
import random
import time
import json

# Konfiguracja połączenia z klastrem AWS
bootstrap_servers = 'ab5e404d779934362aeac99c2e98d15b-263813520.us-east-1.elb.amazonaws.com:9094'
topic = 'orders' # temat z 3 partycjami z Task 1

conf = {
    'bootstrap.servers': bootstrap_servers,
    'client.id': 'python-producer'
}

producer = Producer(conf)

# Słownik osób, które mogą składać zamówienia (ID = KLUCZ)
people = {
    "user_101": "Alicja",
    "user_102": "Bartek",
    "user_103": "Celina",
    "user_104": "Damian"
}

def delivery_report(err, msg):
    if err is not None:
        print(f"Błąd dostarczenia wiadomości: {err}")
    else:
        # Odczytanie, na którą partycję Kafka wrzuciła wiadomość
        print(f"Sukces! Partycja: [{msg.partition()}] | Klucz: {msg.key().decode('utf-8')}")

print("Rozpoczynam wysyłanie 15 losowych zamówień...")

for i in range(1, 16):
    person_id = random.choice(list(people.keys()))
    person_name = people[person_id]
    
    #  losowe zamówienie
    order_data = {
        "order_id": i,
        "customer": person_name,
        "item": f"Produkt-{random.randint(1, 100)}",
        "price": round(random.uniform(15.0, 300.0), 2)
    }
    
    producer.produce(
        topic,
        key=person_id.encode('utf-8'),
        value=json.dumps(order_data).encode('utf-8'),
        callback=delivery_report
    )
    time.sleep(0.5) 

producer.flush()
print("Wszystkie zamówienia zostały wysłane!")