from inventory import parse_inventory

assert parse_inventory("sku,quantity\nA,2\n") == [("A", 2)]
