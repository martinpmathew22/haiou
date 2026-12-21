kubectl exec -i deploy/mongodb -n monitoring -- \
  mongoimport \
  --uri="mongodb://admin:secretpassword@localhost:27017/ecommerce?authSource=admin" \
  --collection=products \
  --jsonArray \
  --mode=upsert \
  --upsertFields=sku < products.json