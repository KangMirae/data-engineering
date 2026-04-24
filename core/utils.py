# core/utils.py
import re

def mask_pii_data(data: dict) -> dict:
    """
    Masks sensitive HR data (PII) according to project security patterns.
    """
    masked = data.copy()

    # 1. Passport: Show only last 2 characters, prefix with "PAS****"
    if "passport" in masked and masked["passport"]:
        p = str(masked["passport"])
        masked["passport"] = f"PAS****{p[-2:]}" if len(p) >= 2 else "PAS****"

    # 2. IBAN: Show first 4 and last 4 characters, mask the middle with "****"
    if "iban" in masked and masked["iban"]:
        i = str(masked["iban"])
        masked["iban"] = f"{i[:4]}****{i[-4:]}" if len(i) >= 8 else "****"

    # 3. Email: Show first character and domain, mask the rest with "****"
    if "email" in masked and masked["email"]:
        email = masked["email"]
        if "@" in email:
            prefix, domain = email.split("@", 1)
            masked["email"] = f"{prefix[0]}***@{domain}" if prefix else f"***@{domain}"

    # 4. Salary: [SALARY_PRESENT]
    if "salary" in masked and masked["salary"] is not None:
        masked["salary"] = "[SALARY_PRESENT]"

    return masked