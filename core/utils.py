import re

def mask_pii_data(data: dict) -> dict:
    """
    Masks sensitive HR data (PII) according to project security patterns.
    """
    masked = data.copy()

    # 1. Passport: PAS****78
    if "passport" in masked and masked["passport"]:
        p = str(masked["passport"])
        masked["passport"] = f"PAS****{p[-2:]}" if len(p) >= 2 else "PAS****"

    # 2. IBAN: ES21****1234
    if "iban" in masked and masked["iban"]:
        i = str(masked["iban"])
        masked["iban"] = f"{i[:4]}****{i[-4:]}" if len(i) >= 8 else "****"

    # 3. Email: p***@gmail.com
    if "email" in masked and masked["email"]:
        email = masked["email"]
        if "@" in email:
            prefix, domain = email.split("@")
            masked["email"] = f"{prefix[0]}***@{domain}" if prefix else f"***@{domain}"

    # 4. Salary: [SALARY_PRESENT]
    if "salary" in masked:
        masked["salary"] = "[SALARY_PRESENT]"

    return masked