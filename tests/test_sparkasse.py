#!/usr/bin/env python3

import random
from collections import OrderedDict
from datetime import datetime
from decimal import Decimal

import pytest
from utils import fake_iban

from beancount.core.data import Transaction, Posting, new_metadata, EMPTY_SET
from beancount.core.amount import Amount
from beancount_import_sparkasse.importers import SparkasseCSVCAMTImporter as sparkasse


def make_csv_row(fields, kwargs):
    csv_row = OrderedDict()
    for field in fields:
        if field == "Betrag":
            csv_row[field] = "0,00"
        else:
            csv_row[field] = ""
    csv_row.update(kwargs)
    return csv_row


def csv_row_to_str(csv_row: dict[str, str]):
    return ";".join([f'"{field}"' for field in csv_row.values()])

    return


@pytest.fixture
def csv_file(tmp_path):
    file = tmp_path / "test_file.csv"
    file.write_text(
        sparkasse(iban="foo", importer_account="foo").expected_header + "\n"
    )
    return file


def test_identify(tmp_path):
    file = tmp_path / "identify.csv"
    iban = fake_iban()
    importer = sparkasse(iban=iban, importer_account="irrelevant")
    csv_row = csv_row_to_str(
        make_csv_row(fields=importer.fields, kwargs={"Auftragskonto": iban})
    )

    importer.expected_header
    file.write_text(importer.expected_header + "\n" + csv_row)
    assert importer.identify(str(file))

    fields = importer.expected_header.split(importer.delimiter)
    random.shuffle(fields)
    unexpected_header = importer.delimiter.join(fields)
    file.write_text(unexpected_header + "\n" + csv_row)
    assert not importer.identify(str(file))


def test_extract_date(csv_file):
    importer = sparkasse(
        iban="irrelevant", importer_account="irrelevant", file_encoding="utf-8"
    )
    booking_date = "01.01.99"
    row = csv_row_to_str(
        make_csv_row(fields=importer.fields, kwargs={"Valutadatum": booking_date})
    )

    with open(csv_file, "a") as f:
        f.write(row)

    txns = importer.extract(str(csv_file))
    assert txns[0].date == datetime.strptime(booking_date, "%d.%m.%y").date()


def test_csv_to_txn():
    date_format = "%Y-%m-%d"
    owner_iban = fake_iban()
    booking_date = "2000-01-01"
    posting_type = "KARTENZAHLUNG"
    reference = "reference"
    payee_name = "name"
    payee_iban = fake_iban()
    payee_bic = "bic"
    amount = "1,23"
    currency = "EUR"

    importer = sparkasse(
        iban=owner_iban, importer_account="irrelevant", date_format=date_format
    )
    csv_row = make_csv_row(
        fields=importer.fields,
        kwargs={
            "Auftragskonto": owner_iban,
            "Valutadatum": booking_date,
            "Buchungstext": posting_type,
            "Verwendungszweck": reference,
            "Beguenstigter/Zahlungspflichtiger": payee_name,
            "Kontonummer/IBAN": payee_iban,
            "BIC (SWIFT-Code)": payee_bic,
            "Betrag": amount,
            "Waehrung": currency,
        },
    )

    txn = importer.csv_to_txn(csv_row=csv_row)
    assert txn.owner_iban == owner_iban
    assert txn.date == datetime.strptime(booking_date, date_format).date()
    assert txn.posting_type == posting_type
    assert txn.reference == reference
    assert txn.payee_name == payee_name
    assert txn.payee_iban == payee_iban
    assert txn.payee_bic == payee_bic
    assert txn.amount == Decimal("1.23")
    assert txn.currency == currency


def test_extract(csv_file):
    date_format = "%Y-%m-%d"
    owner_iban = fake_iban()
    booking_date = "2000-01-01"
    posting_type = "KARTENZAHLUNG"
    reference = "reference"
    payee_name = "name"
    payee_iban = fake_iban()
    payee_bic = "bic"
    amount = "1,23"
    currency = "EUR"

    importer = sparkasse(
        iban="irrelevant",
        importer_account="irrelevant",
        file_encoding="utf-8",
        date_format=date_format,
    )
    csv_row = csv_row_to_str(
        make_csv_row(
            fields=importer.fields,
            kwargs={
                "Auftragskonto": owner_iban,
                "Valutadatum": booking_date,
                "Buchungstext": posting_type,
                "Verwendungszweck": reference,
                "Beguenstigter/Zahlungspflichtiger": payee_name,
                "Kontonummer/IBAN": payee_iban,
                "BIC (SWIFT-Code)": payee_bic,
                "Betrag": amount,
                "Waehrung": currency,
            },
        )
    )

    with open(csv_file, "a") as f:
        f.write(csv_row)

    txns = importer.extract(str(csv_file))
    assert len(txns) == 1
    assert txns[0].date == datetime.strptime(booking_date, date_format).date()
    assert txns[0].narration == reference
    assert txns[0].payee == payee_name
    assert len(txns[0].postings) == 1
    assert txns[0].postings[0].units.number == Decimal("1.23")
    assert txns[0].postings[0].units.currency == currency


def create_test_transaction(date_str: str, amount: str, payee: str, narration: str, filename: str = "test.csv", lineno: int = 1):
    """Create a test transaction for deduplication testing."""
    return Transaction(
        meta=new_metadata(filename=filename, lineno=lineno),
        date=datetime.strptime(date_str, "%Y-%m-%d").date(),
        flag="*",
        payee=payee,
        narration=narration,
        tags=EMPTY_SET,
        links=EMPTY_SET,
        postings=[
            Posting(
                account="Assets:DE:Sparkasse:Giro",
                units=Amount(number=Decimal(amount), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            )
        ]
    )


def test_deduplication_identical_transactions():
    """Test that identical transactions are considered duplicates."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    # Create two identical transactions
    txn1 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50", 
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase"
    )
    
    txn2 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase",
        filename="test2.csv",
        lineno=2
    )
    
    # Test if they are considered duplicates
    result = importer.cmp(txn1, txn2)
    assert result, "Identical transactions should be considered duplicates"


def test_deduplication_different_amounts():
    """Test that transactions with different amounts are not duplicates."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    txn1 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50", 
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase"
    )
    
    txn2 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.51",  # Different amount
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase"
    )
    
    result = importer.cmp(txn1, txn2)
    assert not result, "Transactions with different amounts should not be duplicates"


def test_deduplication_different_dates():
    """Test that transactions with different dates are not duplicates."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    txn1 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase"
    )
    
    txn2 = create_test_transaction(
        date_str="2023-01-16",  # Different date
        amount="-10.50",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase"
    )
    
    result = importer.cmp(txn1, txn2)
    assert not result, "Transactions with different dates should not be duplicates"


def test_deduplication_different_payee():
    """Test that transactions with different payees are not duplicates."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    txn1 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase"
    )
    
    txn2 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50",
        payee="GOOGLE PAYMENTS",  # Different payee
        narration="Online purchase"
    )
    
    result = importer.cmp(txn1, txn2)
    assert not result, "Transactions with different payees should not be duplicates"


def test_deduplication_different_narration():
    """Test that transactions with different narrations are not duplicates."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    txn1 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase"
    )
    
    txn2 = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50",
        payee="AMAZON EU S.A.R.L.",
        narration="Different purchase"  # Different narration
    )
    
    result = importer.cmp(txn1, txn2)
    assert not result, "Transactions with different narrations should not be duplicates"


def test_deduplication_with_multiple_postings():
    """Test deduplication works when transactions have multiple postings."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    # Create transaction with multiple postings
    txn1 = Transaction(
        meta=new_metadata(filename="test1.csv", lineno=1),
        date=datetime.strptime("2023-01-15", "%Y-%m-%d").date(),
        flag="*",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase",
        tags=EMPTY_SET,
        links=EMPTY_SET,
        postings=[
            Posting(
                account="Assets:DE:Sparkasse:Giro",
                units=Amount(number=Decimal("-10.50"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            ),
            Posting(
                account="Expenses:Shopping",
                units=Amount(number=Decimal("10.50"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            )
        ]
    )
    
    # Create similar transaction with different second posting
    txn2 = Transaction(
        meta=new_metadata(filename="test2.csv", lineno=2),
        date=datetime.strptime("2023-01-15", "%Y-%m-%d").date(),
        flag="*",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase",
        tags=EMPTY_SET,
        links=EMPTY_SET,
        postings=[
            Posting(
                account="Assets:DE:Sparkasse:Giro",
                units=Amount(number=Decimal("-10.50"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            ),
            Posting(
                account="Expenses:Books",  # Different expense account
                units=Amount(number=Decimal("10.50"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            )
        ]
    )
    
    result = importer.cmp(txn1, txn2)
    assert result, "Transactions should be duplicates despite different posting structure"


def test_deduplication_non_transactions():
    """Test that non-transaction entries are not considered duplicates."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    from beancount.core.data import Balance
    
    # Create a balance entry
    balance = Balance(
        meta=new_metadata(filename="test.csv", lineno=1),
        date=datetime.strptime("2023-01-15", "%Y-%m-%d").date(),
        account="Assets:DE:Sparkasse:Giro",
        amount=Amount(number=Decimal("100.00"), currency="EUR"),
        tolerance=None,
        diff_amount=None,
    )
    
    txn = create_test_transaction(
        date_str="2023-01-15",
        amount="-10.50",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase"
    )
    
    result = importer.cmp(balance, txn)
    assert not result, "Balance and transaction should not be considered duplicates"


def test_deduplication_different_posting_counts():
    """Test that transactions with different numbers of postings can still be duplicates."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    # Transaction with single posting (only bank account)
    txn1 = Transaction(
        meta=new_metadata(filename="test1.csv", lineno=1),
        date=datetime.strptime("2023-01-15", "%Y-%m-%d").date(),
        flag="*",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase",
        tags=EMPTY_SET,
        links=EMPTY_SET,
        postings=[
            Posting(
                account="Assets:DE:Sparkasse:Giro",
                units=Amount(number=Decimal("-25.99"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            )
        ]
    )
    
    # Transaction with multiple postings (bank account + expense accounts)
    txn2 = Transaction(
        meta=new_metadata(filename="test2.csv", lineno=2),
        date=datetime.strptime("2023-01-15", "%Y-%m-%d").date(),
        flag="*",
        payee="AMAZON EU S.A.R.L.",
        narration="Online purchase",
        tags=EMPTY_SET,
        links=EMPTY_SET,
        postings=[
            Posting(
                account="Assets:DE:Sparkasse:Giro",
                units=Amount(number=Decimal("-25.99"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            ),
            Posting(
                account="Expenses:Books",
                units=Amount(number=Decimal("15.99"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            ),
            Posting(
                account="Expenses:Shipping",
                units=Amount(number=Decimal("10.00"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            )
        ]
    )
    
    result = importer.cmp(txn1, txn2)
    assert result, "Transactions should be duplicates despite different posting counts"


def test_deduplication_same_total_different_structure():
    """Test that transactions with same total but different posting structure are duplicates."""
    importer = sparkasse(
        iban="DE01234567890123456789",
        importer_account="Assets:DE:Sparkasse:Giro"
    )
    
    # Transaction structured as: bank -50, expense +50
    txn1 = Transaction(
        meta=new_metadata(filename="test1.csv", lineno=1),
        date=datetime.strptime("2023-01-15", "%Y-%m-%d").date(),
        flag="*",
        payee="GROCERY STORE",
        narration="Weekly shopping",
        tags=EMPTY_SET,
        links=EMPTY_SET,
        postings=[
            Posting(
                account="Assets:DE:Sparkasse:Giro",
                units=Amount(number=Decimal("-50.00"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            ),
            Posting(
                account="Expenses:Groceries",
                units=Amount(number=Decimal("50.00"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            )
        ]
    )
    
    # Transaction structured as: bank -50, expense1 +30, expense2 +20  
    txn2 = Transaction(
        meta=new_metadata(filename="test2.csv", lineno=2),
        date=datetime.strptime("2023-01-15", "%Y-%m-%d").date(),
        flag="*",
        payee="GROCERY STORE",
        narration="Weekly shopping",
        tags=EMPTY_SET,
        links=EMPTY_SET,
        postings=[
            Posting(
                account="Assets:DE:Sparkasse:Giro",
                units=Amount(number=Decimal("-50.00"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            ),
            Posting(
                account="Expenses:Food",
                units=Amount(number=Decimal("30.00"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            ),
            Posting(
                account="Expenses:Household",
                units=Amount(number=Decimal("20.00"), currency="EUR"),
                cost=None,
                price=None,
                flag=None,
                meta=None,
            )
        ]
    )
    
    result = importer.cmp(txn1, txn2)
    assert result, "Transactions should be duplicates when bank amount and totals match"
