"""Server-authoritative contract offers and signed confirmation details."""
from flask import current_app
from itsdangerous import URLSafeTimedSerializer, BadSignature
from season_config import SEASON, SEASON_DATA

CONTRACT_ACTIONS = {'exercise_option', 'decline_option', 'tender_arbitration', 'decline_arbitration', 'accept_ltc'}

def ltc_terms(row):
    if row['contract_type'] != 'A' or not row['franchise'] or not 3 <= float(row['service_time'] or 0) < 6:
        return []
    offer = SEASON_DATA.get('ltc_offers', {}).get(str(row['id']))
    if not offer or int(float(row['service_time']) + 1) != offer['stage']:
        return []
    return [{'years': int(years), 'salary': salary, 'total': int(years) * salary,
             'expires': SEASON + int(years) - 1}
            for years, salary in sorted(offer['terms'].items(), key=lambda item: int(item[0]))]

def confirmation_details(row, action, years=None):
    from roster_app import pending_option_decision, pending_arbitration_decision, compute_expiry
    salary = float(row['salary'] or 0)
    player = f"{row['name']} ({row['franchise']})"
    if action in {'exercise_option', 'decline_option'} and not pending_option_decision(row):
        raise ValueError('This player has no pending team option')
    if action in {'tender_arbitration', 'decline_arbitration'} and not pending_arbitration_decision(row):
        raise ValueError('This player has no pending arbitration decision')
    if action == 'exercise_option':
        message = f"Exercise {player}'s {SEASON} team option at ${salary:,.0f}? Final contract season: {compute_expiry(row)}. The option becomes guaranteed. Payroll already includes this salary; accepting does not add it again."
    elif action == 'decline_option':
        message = f"Decline {player}'s {SEASON} team option at ${salary:,.0f}? Release the player to free agency and pay a 10% buyout of ${round(salary * .1, 2):,.2f}. Remove the salary from payroll; the buyout reduces cap space and net balance."
    elif action == 'tender_arbitration':
        message = f"Tender {player}'s {SEASON} arbitration contract at ${salary:,.0f} for this season? Projected final team-control season: {compute_expiry(row)}. Future arbitration salaries are not fixed. Payroll already includes this salary; tendering does not add it again. LTC offers remain available."
    elif action == 'decline_arbitration':
        message = f"Non-tender {player}'s {SEASON} arbitration contract at ${salary:,.0f}? Release the player to free agency immediately, with no waiver or buyout, and remove this salary from payroll. LTC offers will no longer be available."
    elif action == 'accept_ltc':
        term = next((t for t in ltc_terms(row) if t['years'] == years), None)
        if term is None:
            raise ValueError('This LTC length is not available for this player')
        message = (f"Accept a {years}-year LTC for {player}, covering {SEASON}–{term['expires']}? "
                   f"Annual salary: ${term['salary']:,.0f}. Total guaranteed: ${term['total']:,.0f}. "
                   f"Final contract season: {term['expires']}; free agency: {term['expires']+1}. "
                   f"No team option. Replace the ${salary:,.0f} arbitration salary with ${term['salary']:,.0f} per year "
                   f"(current payroll change: ${term['salary']-salary:+,.0f}). This fixes all covered salaries and resolves the arbitration decision.")
    else:
        raise ValueError('Unknown contract action')
    fields = ('id','franchise','contract_type','salary','service_time','contract_initial_season',
              'contract_length','contract_expires','contract_option','option_decision','arbitration_decision','roster_status')
    return {'action': action, 'years': years, 'season': SEASON, 'state': {k: row[k] for k in fields}, 'message': message}

def serializer():
    return URLSafeTimedSerializer(current_app.secret_key, salt='bnsl-contract-confirmation')

def validate_confirmation(token, details):
    try:
        return serializer().loads(token or '', max_age=600) == details
    except (BadSignature, TypeError):
        return False
