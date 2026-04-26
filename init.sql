-- enable replication user
ALTER USER hamim WITH REPLICATION;

CREATE TABLE public.products (
	product_id int8 NULL,
	product_name text NULL,
	category text NULL,
	price int8 NULL,
	created_at text NULL
);

INSERT INTO public.products (product_id,product_name,category,price,created_at) VALUES
	 (101,'Laptop Asus Zenbook','Electronics',15000000,'2024-01-01 10:00:00'),
	 (102,'iPhone 13','Electronics',12000000,'2024-01-02 11:00:00'),
	 (103,'Meja Kerja','Furniture',2000000,'2024-01-03 09:30:00'),
	 (104,'Kursi Gaming','Furniture',3500000,'2024-01-04 13:15:00'),
	 (105,'Headset Logitech','Accessories',750000,'2024-01-05 15:45:00');


CREATE TABLE public.transactions (
	transaction_id text NULL,
	order_date text NULL,
	product_id int8 NULL,
	quantity int8 NULL,
	status text NULL
);

ALTER TABLE public.transactions REPLICA IDENTITY FULL;

INSERT INTO public.transactions (transaction_id,order_date,product_id,quantity,status) VALUES
	 ('196703d5-4d93-4d48-8d3d-9f74cd59a75d','2024-02-01 10:15:00',101,2,'PAID'),
	 ('d06218e3-e3b2-441e-86fb-01a91bc5608c','2024-02-01 10:15:00',105,6,'PAID'),
	 ('ac9eedc3-f9c1-457d-ae13-56e425baf978','2024-02-02 11:20:00',102,1,'PAID'),
	 ('707a238a-c4ba-4b73-b1f0-e50e0b2d4299','2024-02-03 14:10:00',103,3,'CANCELLED'),
	 ('7d214481-0fb5-420b-9942-9abd04afbcc4','2024-02-05 16:45:00',104,7,'PAID'),
	 ('dcf52b7b-0c34-4e49-9c72-dda634eab33a','2024-02-06 9:00:00',105,2,'PAID');
