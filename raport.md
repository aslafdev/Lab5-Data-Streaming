# Task -1

```
PS C:\Users\aslaf\suu-kafka> aws eks update-kubeconfig --region us-east-1 --name suu-cluster-1
Added new context arn:aws:eks:us-east-1:767397723790:cluster/suu-cluster-1 to C:\Users\aslaf\.kube\config
PS C:\Users\aslaf\suu-kafka> kubectl get nodes
NAME                            STATUS   ROLES    AGE   VERSION
ip-172-31-43-185.ec2.internal   Ready    <none>   21m   v1.35.5-eks-3385e9b
ip-172-31-69-178.ec2.internal   Ready    <none>   21m   v1.35.5-eks-3385e9b
PS C:\Users\aslaf\suu-kafka> kubectl --namespace kube-system get pods
NAME                              READY   STATUS    RESTARTS   AGE
aws-node-grd99                    2/2     Running   0          21m
aws-node-ndgtc                    2/2     Running   0          21m
coredns-7fc5967d79-mfj75          1/1     Running   0          26m
coredns-7fc5967d79-wwz5f          1/1     Running   0          26m
eks-node-monitoring-agent-9xjqw   1/1     Running   0          21m
eks-node-monitoring-agent-gv2ft   1/1     Running   0          21m
eks-pod-identity-agent-sgkwx      1/1     Running   0          21m
eks-pod-identity-agent-vklbc      1/1     Running   0          21m
kube-proxy-cflqp                  1/1     Running   0          21m
kube-proxy-lcmpx                  1/1     Running   0          21m
metrics-server-b8c45bcb8-l8sn6    1/1     Running   0          26m
metrics-server-b8c45bcb8-qrkhj    1/1     Running   0          26m
PS C:\Users\aslaf\suu-kafka>
```

# Task 0
```
PS C:\Users\aslaf\suu-kafka> kubectl get pods -n suu-kafka
NAME                                                 READY   STATUS    RESTARTS   AGE
strimzi-cluster-operator-57856f5f9b-w472w            1/1     Running   0          6m6s
suu-kafka-cluster-dual-role-0                        1/1     Running   0          4m46s
suu-kafka-cluster-dual-role-1                        1/1     Running   0          4m46s
suu-kafka-cluster-dual-role-2                        1/1     Running   0          4m46s
suu-kafka-cluster-entity-operator-7b6d485b6b-dst75   2/2     Running   0          4m2s
```

# Task 1

**Tunel**:
```
kubectl port-forward svc/kafka-ui 8080:80 -n suu-kafka
Forwarding from 127.0.0.1:8080 -> 8080
Forwarding from [::1]:8080 -> 8080
```

Topic *orders*:
```
 kubectl exec -it kafka-client -n suu-kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server suu-kafka-cluster-kafka-bootstrap:9092 --list
 orders
```

**Wysyłanie wiadomości**:

```
PS C:\Users\aslaf\suu-kafka> kubectl exec -it kafka-client -n suu-kafka -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server suu-kafka-cluster-kafka-bootstrap:9092 --topic orders
>Hello From Terminal
>^Ccommand terminated with exit code 130
PS C:\Users\aslaf\suu-kafka> kubectl exec -it kafka-client -n suu-kafka -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server suu-kafka-cluster-kafka-bootstrap:9092 --topic orders --from-beginning
Hello From Terminal
^CProcessed a total of 1 messages
command terminated with exit code 130
```

**UI z wiadomością**:

![](t1a.png)

# Task 2

**Tworzenie tematów do testów:**
```text
PS C:\Users\aslaf\suu-kafka> kubectl exec -it kafka-client -n suu-kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server suu-kafka-cluster-kafka-bootstrap:9092 --create --topic test-1p-1r --partitions 1 --replication-factor 1
Created topic test-1p-1r.

PS C:\Users\aslaf\suu-kafka> kubectl exec -it kafka-client -n suu-kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server suu-kafka-cluster-kafka-bootstrap:9092 --create --topic test-10p-1r --partitions 10 --replication-factor 1
Created topic test-10p-1r.

PS C:\Users\aslaf\suu-kafka> kubectl exec -it kafka-client -n suu-kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server suu-kafka-cluster-kafka-bootstrap:9092 --create --topic test-10p-3r --partitions 10 --replication-factor 3
Created topic test-10p-3r.
```

---

**Wyniki pomiarów opóźnienia i przepustowości:**
*(Testy wykonane za pomocą `kafka-producer-perf-test.sh` dla 50 000 wiadomości o rozmiarze 100 bajtów, `acks=all`)*

* **1 partycja, 1 replika:**
  * **Przepustowość:** 29 976.02 records/sec (2.86 MB/sec)
  * **Średnie opóźnienie:** 287.90 ms

* **10 partycji, 1 replika:**
  * **Przepustowość:** 35 612.54 records/sec (3.40 MB/sec)
  * **Średnie opóźnienie:** 166.19 ms

* **10 partycji, 3 repliki:**
  * **Przepustowość:** 20 308.69 records/sec (1.94 MB/sec)
  * **Średnie opóźnienie:** 76.19 ms

**Podgląd utworzonych tematów w interfejsie graficznym:**

![](t2.png)

# Task 3

**Terminal `Consumer.py`:**
```
PS C:\Users\aslaf\suu-kafka> uv run .\Consumer.py
Nasłuchiwanie wiadomości na temacie 'orders'...
------------------------------------------------------------
Partycja: [2] | Klucz: Brak klucza | Wiadomość: Hello From Terminal
Partycja: [1] | Klucz: user_101 | Wiadomość: {"order_id": 1, "customer": "Alicja", "item": "Produkt-96", "price": 138.96}
Partycja: [0] | Klucz: user_102 | Wiadomość: {"order_id": 2, "customer": "Bartek", "item": "Produkt-86", "price": 141.19}
Partycja: [1] | Klucz: user_101 | Wiadomość: {"order_id": 3, "customer": "Alicja", "item": "Produkt-44", "price": 65.64}
Partycja: [2] | Klucz: user_103 | Wiadomość: {"order_id": 4, "customer": "Celina", "item": "Produkt-82", "price": 295.2}
Partycja: [2] | Klucz: user_103 | Wiadomość: {"order_id": 5, "customer": "Celina", "item": "Produkt-71", "price": 246.91}
Partycja: [0] | Klucz: user_102 | Wiadomość: {"order_id": 6, "customer": "Bartek", "item": "Produkt-13", "price": 54.15}
Partycja: [0] | Klucz: user_102 | Wiadomość: {"order_id": 7, "customer": "Bartek", "item": "Produkt-72", "price": 195.83}
Partycja: [2] | Klucz: user_104 | Wiadomość: {"order_id": 8, "customer": "Damian", "item": "Produkt-34", "price": 255.24}
Partycja: [0] | Klucz: user_102 | Wiadomość: {"order_id": 9, "customer": "Bartek", "item": "Produkt-22", "price": 152.58}
Partycja: [2] | Klucz: user_103 | Wiadomość: {"order_id": 10, "customer": "Celina", "item": "Produkt-30", "price": 21.16}
Partycja: [2] | Klucz: user_104 | Wiadomość: {"order_id": 11, "customer": "Damian", "item": "Produkt-59", "price": 94.72}
Partycja: [0] | Klucz: user_102 | Wiadomość: {"order_id": 12, "customer": "Bartek", "item": "Produkt-54", "price": 93.71}
Partycja: [0] | Klucz: user_102 | Wiadomość: {"order_id": 13, "customer": "Bartek", "item": "Produkt-28", "price": 276.38}
Partycja: [1] | Klucz: user_101 | Wiadomość: {"order_id": 14, "customer": "Alicja", "item": "Produkt-66", "price": 234.85}
Partycja: [1] | Klucz: user_101 | Wiadomość: {"order_id": 15, "customer": "Alicja", "item": "Produkt-62", "price": 38.09}
```

**Terminal `Prodcer.py`:**

```
PS C:\Users\aslaf\suu-kafka> uv run .\Producer.py
Rozpoczynam wysyłanie 15 losowych zamówień...
Sukces! Partycja: [1] | Klucz: user_101
Sukces! Partycja: [0] | Klucz: user_102
Sukces! Partycja: [1] | Klucz: user_101
Sukces! Partycja: [2] | Klucz: user_103
Sukces! Partycja: [2] | Klucz: user_103
Sukces! Partycja: [0] | Klucz: user_102
Sukces! Partycja: [0] | Klucz: user_102
Sukces! Partycja: [2] | Klucz: user_104
Sukces! Partycja: [0] | Klucz: user_102
Sukces! Partycja: [2] | Klucz: user_103
Sukces! Partycja: [2] | Klucz: user_104
Sukces! Partycja: [0] | Klucz: user_102
Sukces! Partycja: [0] | Klucz: user_102
Sukces! Partycja: [1] | Klucz: user_101
Sukces! Partycja: [1] | Klucz: user_101
Wszystkie zamówienia zostały wysłane!
```


**Podgląd  w interfejsie graficznym:**

![](t3.png)