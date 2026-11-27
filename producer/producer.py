import json
import random
import time
import uuid
from datetime import datetime

from kafka import KafkaProducer

TOPIC = "transactions"
TX_PAR_SECONDE = 50

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

random.seed(42)
clients = [f"C{random.randint(10**8, 10**9)}" for _ in range(3000)]
marchands = [f"M{random.randint(10**8, 10**9)}" for _ in range(300)]
mules = [f"C{random.randint(10**8, 10**9)}" for _ in range(15)]
soldes = {c: round(random.uniform(100, 20000), 2) for c in clients + mules}
random.seed()


def creer_transaction(type_tx, montant, emetteur, destinataire, fraude):
    ancien_solde = soldes.get(emetteur, 0)
    nouveau_solde = max(ancien_solde - montant, 0)
    soldes[emetteur] = nouveau_solde
    if destinataire in soldes:
        soldes[destinataire] += montant
    return {
        "tx_id": str(uuid.uuid4()),
        "timestamp": datetime.now().isoformat(),
        "step": datetime.now().hour,
        "type": type_tx,
        "amount": round(montant, 2),
        "sender_id": emetteur,
        "receiver_id": destinataire,
        "oldbalanceOrg": round(ancien_solde, 2),
        "newbalanceOrig": round(nouveau_solde, 2),
        "isFraud": fraude,
    }


def transaction_normale():
    emetteur = random.choice(clients)
    type_tx = random.choices(["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN"],
                             weights=[50, 15, 20, 15])[0]
    if type_tx == "PAYMENT":
        return creer_transaction(type_tx, random.uniform(5, 300), emetteur, random.choice(marchands), 0)
    montant = random.uniform(10, 0.4 * max(soldes[emetteur], 100))
    return creer_transaction(type_tx, montant, emetteur, random.choice(clients), 0)


def scenario_fraude():
    victime, mule = random.choice(clients), random.choice(mules)
    montant = max(soldes[victime], 500)
    soldes[victime] = montant
    return [
        creer_transaction("TRANSFER", montant, victime, mule, 1),
        creer_transaction("CASH_OUT", montant, mule, random.choice(clients), 1),
    ]


print(f"Envoi de {TX_PAR_SECONDE} transactions/seconde vers le topic '{TOPIC}' (Ctrl+C pour arrêter)")
compteur = 0
while True:
    lot = scenario_fraude() if random.random() < 0.005 else [transaction_normale()]
    for tx in lot:
        if random.random() < 0.01:
            tx["amount"] = None
        producer.send(TOPIC, tx)
        compteur += 1
        if compteur % 1000 == 0:
            print(f"{compteur} transactions envoyées")
    time.sleep(1 / TX_PAR_SECONDE)
