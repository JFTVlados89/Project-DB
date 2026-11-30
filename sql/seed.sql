BEGIN;

-- 1. Категории товаров (5 значений)
INSERT INTO category (category_name) VALUES
    ('Apparel'),
    ('Books'),
    ('Electronics'),
    ('Footwear'),
    ('Home Appliances')
ON CONFLICT (category_name) DO NOTHING;

-- 2. Возрастные группы (5 диапазонов)
INSERT INTO age_group (range_code) VALUES
    ('18-24'),
    ('25-34'),
    ('35-44'),
    ('45-54'),
    ('55+')
ON CONFLICT (range_code) DO NOTHING;

-- 3. Пол клиента (3 значения)
INSERT INTO gender (gender_name) VALUES
    ('Female'),
    ('Male'),
    ('Non-Binary')
ON CONFLICT (gender_name) DO NOTHING;

-- 4. Способы доставки (3 тарифа)
INSERT INTO shipping_method (method_name, base_cost) VALUES
    ('Standard', 5.00),
    ('Express', 15.00),
    ('Overnight', 30.00)
ON CONFLICT (method_name) DO NOTHING;

-- 5. Локации покупателей (15 значений; для Singapore страна не указана -> NULL)
INSERT INTO location (city, country) VALUES
    ('Berlin', 'Germany'),
    ('Cape Town', 'South Africa'),
    ('Chicago', 'USA'),
    ('Dubai', 'UAE'),
    ('Houston', 'USA'),
    ('London', 'UK'),
    ('Los Angeles', 'USA'),
    ('Mumbai', 'India'),
    ('New York', 'USA'),
    ('Paris', 'France'),
    ('Phoenix', 'USA'),
    ('Singapore', NULL),
    ('Sydney', 'Australia'),
    ('Tokyo', 'Japan'),
    ('Toronto', 'Canada')
ON CONFLICT (city, country) DO NOTHING;

COMMIT;