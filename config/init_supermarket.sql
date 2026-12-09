CREATE DATABASE IF NOT EXISTS supermarket
CHARACTER SET utf8mb4;

USE supermarket;

CREATE TABLE IF NOT EXISTS ventes (
    transaction_id BIGINT NOT NULL AUTO_INCREMENT,
    date_vente DATE NOT NULL,
    heure_vente TIME NOT NULL,
    produit_id VARCHAR(20) NOT NULL,
    produit VARCHAR(100) NOT NULL,
    categorie VARCHAR(100) NOT NULL,
    quantite INT NOT NULL,
    prix_unitaire DECIMAL(10,2) NOT NULL,
    remise INT DEFAULT 0,
    magasin_id VARCHAR(20) NOT NULL,
    mode_paiement VARCHAR(50) NOT NULL,
    montant_total DECIMAL(12,2) NOT NULL,
    PRIMARY KEY (transaction_id)
) ENGINE=InnoDB AUTO_INCREMENT=2000001;

SHOW TABLES;
DESCRIBE ventes;
SELECT COUNT(*) AS nombre_transactions FROM ventes;
