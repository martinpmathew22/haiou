db.runCommand({
  collMod: "products",
  validator: {
    $jsonSchema: {
      title: "Product",
      bsonType: "object",
      required: ["sku", "name", "category", "price", "stock"],
      properties: {
        _id: {
          bsonType: "string"
        },
        sku: {
          bsonType: "string",
          description: "Unique product code"
        },
        name: {
          bsonType: "string",
          description: "Product name"
        },
        description: {
          bsonType: "string"
        },
        category: {
          bsonType: "string"
        },
        price: {
          bsonType: ["double", "int", "decimal"],
          minimum: 0
        },
        currency: {
          bsonType: "string"
        },
        stock: {
          bsonType: "int",
          minimum: 0
        },
        status: {
          bsonType: "string",
          enum: ["active", "inactive", "out_of_stock"]
        },
        created_at: {
          bsonType: "string"
        }
      }
    }
  },
  validationLevel: "strict",
  validationAction: "error"
});
