from confluent_kafka import Consumer, KafkaError

# Konfiguracja połączenia z klastrem AWS
bootstrap_servers = 'ab5e404d779934362aeac99c2e98d15b-263813520.us-east-1.elb.amazonaws.com:9094'
topic = 'orders'

conf = {
    'bootstrap.servers': bootstrap_servers,
    'group.id': 'python-consumer-group-1',
    'auto.offset.reset': 'earliest' 
}

consumer = Consumer(conf)
consumer.subscribe([topic])

print("Nasłuchiwanie wiadomości na temacie 'orders'...")
print("-" * 60)

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Błąd konsumenta: {msg.error()}")
                break
        
        # Wyciągamy dane z wiadomości
        partition = msg.partition()
        key = msg.key().decode('utf-8') if msg.key() else "Brak klucza"
        value = msg.value().decode('utf-8')
        
        # Wypisujemy wynik (po wzorcach  w partycach)
        print(f"Partycja: [{partition}] | Klucz: {key:<8} | Wiadomość: {value}")
        
except KeyboardInterrupt:
    print("\nZatrzymano konsumenta.")
finally:
    consumer.close()