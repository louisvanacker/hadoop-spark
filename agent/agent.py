import time

import requests
from pymongo import MongoClient

OLLAMA = "http://ollama:11434/api/generate"
MODELE = "llama3.2:3b"
ATTENTE_SECONDES = 5

db = MongoClient("mongodb://mongodb:27017")["fraude"]


def demander_llm(prompt):
    reponse = requests.post(OLLAMA, json={"model": MODELE, "prompt": prompt, "stream": False}, timeout=300)
    return reponse.json()["response"].strip()


def motifs_risque(tx):
    motifs = []
    if tx["compte_vide"] == 1:
        motifs.append("le solde du compte a été entièrement vidé")
    if tx["ecart_moyenne"] >= 3:
        motifs.append(f"le montant est {tx['ecart_moyenne']} fois supérieur à la moyenne habituelle du client")
    if tx["type"] in ("TRANSFER", "CASH_OUT"):
        motifs.append(f"il s'agit d'une opération à risque ({tx['type']})")
    if tx["amount"] >= 10000:
        motifs.append("le montant est élevé")
    return motifs or ["profil de transaction inhabituel"]


def traiter(tx):
    motifs = motifs_risque(tx)
    contexte = (f"Transaction {tx['type']} de {tx['amount']:.2f} euros le {str(tx['timestamp'])[:16]}, "
                f"compte émetteur {tx['sender_id']} vers {tx['receiver_id']}. "
                f"Solde avant : {tx['oldbalanceOrg']:.2f} euros, solde après : {tx['newbalanceOrig']:.2f} euros. "
                f"Score de risque du modèle : {tx['score_risque']:.0%}. "
                f"Motifs : {'; '.join(motifs)}.")

    explication = demander_llm(
        "Tu es analyste anti-fraude dans une banque française. Explique en 4 à 5 phrases simples, "
        "à un conseiller bancaire qui n'est pas informaticien, pourquoi cette transaction a été "
        "signalée comme suspecte et ce qu'il devrait faire. N'invente aucune information.\n\n" + contexte)

    email = demander_llm(
        "Rédige en français un email court (moins de 150 mots) du service sécurité d'une banque à son client. "
        "Une opération de son compte a été suspendue par précaution. Décris l'opération (type, montant, date), "
        "demande-lui de la valider ou de la refuser dans son application mobile, "
        "et rappelle que la banque ne demande jamais de mot de passe ni de code par email. "
        "Ton rassurant et professionnel, sans lien cliquable. Commence par l'objet du mail.\n\n" + contexte)

    db.reponses_agent.insert_one({"tx_id": tx["tx_id"], "score_risque": tx["score_risque"], "motifs": motifs,
                                  "explication_conseiller": explication, "email_client": email})
    db.alertes.update_one({"tx_id": tx["tx_id"]}, {"$set": {"traitee": True}})

    print("=" * 70)
    print(f"ALERTE {tx['tx_id']}  |  score de risque {tx['score_risque']:.0%}")
    print("Motifs :", " ; ".join(motifs))
    print("\n--- Explication pour le conseiller ---\n" + explication)
    print("\n--- Email au client ---\n" + email + "\n")


print("Agent IA démarré : en attente d'alertes de fraude... (Ctrl+C pour arrêter)")
while True:
    alerte = db.alertes.find_one({"traitee": False}, sort=[("timestamp", -1)])
    if alerte:
        traiter(alerte)
        restantes = db.alertes.count_documents({"traitee": False})
        print(f"Alertes encore en attente : {restantes}")
    else:
        time.sleep(ATTENTE_SECONDES)
