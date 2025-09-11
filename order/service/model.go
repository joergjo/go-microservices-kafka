package main

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var ErrInvalidOrder = errors.New("invalid order")

const (
	EventOrderReceived = "order.received"
)

type OrderReceived struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	TimeStamp string `json:"timestamp"`
	Body      Order  `json:"body"`
}

func NewOrderReceived(o Order) OrderReceived {
	return OrderReceived{
		ID:        uuid.New().String(),
		Name:      EventOrderReceived,
		TimeStamp: time.Now().UTC().Format(time.RFC3339),
		Body:      o,
	}
}

type Order struct {
	OrderID  string    `json:"orderId"`
	Products []Product `json:"products"`
	Customer Customer  `json:"customer"`
}

func (o Order) IsValid() bool {
	if o.OrderID == "" || len(o.Products) == 0 || o.Customer.FirstName == "" || o.Customer.LastName == "" || o.Customer.EmailAddress == "" || o.Customer.ShippingAddress.Line1 == "" || o.Customer.ShippingAddress.City == "" || o.Customer.ShippingAddress.State == "" || o.Customer.ShippingAddress.PostalCode == "" {
		return false
	}
	for _, product := range o.Products {
		if product.ProductID == "" || product.Quantity <= 0 {
			return false
		}
	}
	return true
}

// Product represents a single product in an order
type Product struct {
	ProductID string `json:"productId"`
	Quantity  int    `json:"quantity"`
}

// Address represents an customers address
type Address struct {
	Line1      string `json:"line1"`
	Line2      string `json:"line2,omitzero"`
	City       string `json:"city"`
	State      string `json:"state"`
	PostalCode string `json:"postalCode"`
}

// Customer represents information about the customer placing the order
type Customer struct {
	CustomerID      string  `json:"customerId"`
	FirstName       string  `json:"firstName"`
	LastName        string  `json:"lastName"`
	EmailAddress    string  `json:"emailAddress"`
	ShippingAddress Address `json:"shippingAddress"`
}
