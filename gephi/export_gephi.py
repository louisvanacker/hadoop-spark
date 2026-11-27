import csv
import os

from pymongo import MongoClient

db = MongoClient("mongodb://mongodb:27017")["fraude"]
os.makedirs("/app/output/gephi", exist_ok=True)

with open("/app/output/gephi/noeuds.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["Id", "Label", "degre_entrant", "montant_recu", "implique_fraude"])
    for n in db.noeuds.find():
        w.writerow([n["Id"], n["Label"], n["degre_entrant"], n["montant_recu"], n["implique_fraude"]])

with open("/app/output/gephi/aretes.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["Source", "Target", "Type", "Weight", "nb_transactions", "fraude"])
    for a in db.aretes.find():
        w.writerow([a["Source"], a["Target"], "Directed", a["Weight"], a["nb_transactions"], a["fraude"]])

print(f"Export terminé : {db.noeuds.count_documents({})} noeuds, {db.aretes.count_documents({})} arêtes")
print("Fichiers : output/gephi/noeuds.csv et output/gephi/aretes.csv")
