package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	firebase "firebase.google.com/go/v4"
	"firebase.google.com/go/v4/db"
	"firebase.google.com/go/v4/messaging"
	"github.com/joho/godotenv"
	"google.golang.org/api/option"
)

// Struktur data Request
type RequestData struct {
	NamaUser string `json:"nama_user"`
	Status   string `json:"status"`
}

// Struktur data Token Admin
type TransactionData struct {
	ID                 string `json:"id"`
	Status             string `json:"status"`
	LastNotifiedStatus string `json:"last_notified_status"`
	Nama               string `json:"nama"`
	NilaiNota          int64  `json:"nilaiNota"`
	Keperluan          string `json:"keperluan"`
}

type AdminToken struct {
	Token      string `json:"token"`
	DeviceName string `json:"device_name"` // e.g. "Chrome Windows"
	UserEmail  string `json:"user_email"`  // Optional
}

func main() {
	ctx := context.Background()

	// 0. Load .env
	err := godotenv.Load()
	if err != nil {
		log.Println("Note: .env file not found, using system environment variables.")
	}

	// 1. Inisialisasi Firebase
	dbURL := os.Getenv("FIREBASE_DATABASE_URL")
	if dbURL == "" {
		log.Fatal("Error: FIREBASE_DATABASE_URL tidak ditemukan di .env")
	}

	conf := &firebase.Config{
		DatabaseURL: dbURL,
	}

	// Pastikan file "serviceAccountKey.json" ada di satu folder dengan main.go
	saFile := os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")
	if saFile == "" {
		saFile = "serviceAccountKey.json" // Fallback default
	}
	opt := option.WithCredentialsFile(saFile)
	app, err := firebase.NewApp(ctx, conf, opt)
	if err != nil {
		log.Fatalf("Error inisialisasi Firebase: %v\nPastikan file serviceAccountKey.json benar.", err)
	}

	// Client Realtime Database
	rtdbClient, err := app.Database(ctx)
	if err != nil {
		log.Fatalln("Gagal connect Realtime Database:", err)
	}

	// Client Messaging (FCM)
	fcmClient, err := app.Messaging(ctx)
	if err != nil {
		log.Fatalln("Gagal connect FCM:", err)
	}

	fmt.Println("------------------------------------------------")
	fmt.Println("   GOLANG WATCHDOG BERJALAN (POLLING)   ")
	fmt.Println("   Menunggu data di RTDB path 'requests' status 'pending'...")
	fmt.Println("   Cek setiap 5 detik...")
	fmt.Println("------------------------------------------------")

	// 2. Loop Polling
	for {
		// Panggil fungsi cek data requests (existing)
		checkPendingRequests(ctx, rtdbClient, fcmClient)

		// Panggil fungsi cek TransaksiHarian (baru)
		checkTransactionStatusChanges(ctx, rtdbClient, fcmClient)

		// Tunggu 5 detik sebelum cek lagi
		time.Sleep(5 * time.Second)
	}
}

func checkTransactionStatusChanges(ctx context.Context, rtdbClient *db.Client, fcmClient *messaging.Client) {
	ref := rtdbClient.NewRef("TransaksiHarian")

	// Ambil semua transaksi (bisa dioptimalkan dengan query limit/startAt jika data besar)
	var transactions map[string]TransactionData
	if err := ref.Get(ctx, &transactions); err != nil {
		log.Printf("Error checking transactions: %v", err)
		return
	}

	if len(transactions) == 0 {
		return
	}

	for id, trx := range transactions {
		// Logika Deteksi Perubahan:
		// Jika Status != LastNotifiedStatus
		if trx.Status != trx.LastNotifiedStatus {
			// Cegah notifikasi untuk status kosong (data baru belum ada status)
			if trx.Status == "" {
				continue
			}

			fmt.Printf("[TRANSAKSI UPDATE] ID: %s | Status Baru: %s\n", id, trx.Status)

			// 1. Kirim Notif ke Admin
			title := "Update Status Transaksi"
			body := fmt.Sprintf("Transaksi %s (%s) kini berstatus: %s", trx.Nama, formatRupiah(trx.NilaiNota), trx.Status)

			// Kustomisasi untuk status "Menunggu"
			if trx.Status == "Menunggu" {
				title = "BUTUH APPROVAL! ⚠️"
				body = fmt.Sprintf("Transaksi %s (%s) menunggu persetujuan Anda.", trx.Nama, formatRupiah(trx.NilaiNota))
			}

			// Custom payload
			dataPayload := map[string]string{
				"url":  "/dashboard/transactions", // Sesuaikan URL frontend
				"id":   id,
				"type": "transaction_update",
			}

			sendBroadcastNotification(ctx, fcmClient, rtdbClient, title, body, dataPayload)

			// 2. Update last_notified_status di Firebase agar tidak loping
			updateRef := ref.Child(id).Child("last_notified_status")
			if err := updateRef.Set(ctx, trx.Status); err != nil {
				log.Printf("Gagal update last_notified_status ID %s: %v", id, err)
			} else {
				fmt.Println("-> last_notified_status updated.")
			}
		}
	}
}

func formatRupiah(amount int64) string {
	return fmt.Sprintf("Rp %d", amount) // Sederhana, bisa dipercantik library humanize
}

func checkPendingRequests(ctx context.Context, rtdbClient *db.Client, fcmClient *messaging.Client) {
	ref := rtdbClient.NewRef("requests")

	// Query: OrderByChild("status").EqualTo("pending")
	// Hasilnya map[string]RequestData
	var results map[string]RequestData

	// Catatan: Pastikan di Rules RTDB sudah diindex: ".indexOn": ["status"]
	query := ref.OrderByChild("status").EqualTo("pending")
	if err := query.Get(ctx, &results); err != nil {
		log.Printf("Error checking pending requests: %v", err)
		return
	}

	if len(results) == 0 {
		return // Tidak ada data pending
	}

	fmt.Printf("\nDitemukan %d request pending.\n", len(results))

	for id, req := range results {
		fmt.Printf("[PROSES] ID: %s | User: %s\n", id, req.NamaUser)

		// 1. Kirim Notif (Ambil token dari RTDB)
		title := "Approval Baru Masuk!"
		body := "User " + req.NamaUser + " meminta persetujuan data."
		dataPayload := map[string]string{
			"url":  "/dashboard/approvals",
			"type": "new_request",
		}
		sendBroadcastNotification(ctx, fcmClient, rtdbClient, title, body, dataPayload)

		// 2. Update status jadi 'notified'
		// Path: requests/<ID>/status
		statusRef := ref.Child(id).Child("status")
		if err := statusRef.Set(ctx, "notified"); err != nil {
			log.Printf("Gagal update status ID %s: %v", id, err)
		} else {
			fmt.Println("-> Status updated to 'notified'")
		}
	}
}

func sendBroadcastNotification(ctx context.Context, fcmClient *messaging.Client, rtdbClient *db.Client, title, body string, dataPayload map[string]string) {
	// 1. Ambil daftar token dari Realtime Database (path: "admin_tokens")
	// Struktur Grouping per User:
	// admin_tokens: {
	//    "user_id_1": {
	//        "device_id_A": { "token": "...", "device_name": "HP Samsung" },
	//        "device_id_B": { "token": "...", "device_name": "Laptop" }
	//    },
	//    "user_id_2": {
	//        ...
	//    }
	// }
	var tokensRemote map[string]map[string]AdminToken
	ref := rtdbClient.NewRef("admin_tokens")
	if err := ref.Get(ctx, &tokensRemote); err != nil {
		log.Printf("[ERROR] Gagal ambil token dari RTDB: %v", err)
		return
	}

	if len(tokensRemote) == 0 {
		fmt.Println("[INFO] Tidak ada token admin yang tersedia di 'admin_tokens'.")
		return
	}

	// 2. Broadcast ke semua USER -> semua DEVICE
	for userID, devices := range tokensRemote {
		for deviceID, adminData := range devices {
			token := adminData.Token
			if token == "" {
				continue
			}

			devName := adminData.DeviceName
			if devName == "" {
				devName = "Unknown Device (" + deviceID + ")"
			}

			fmt.Printf("-> Mengirim notif ke User [%s] - Device [%s]\n", userID, devName)

			// PENTING: Menggunakan Data-Only Payload agar Frontend bisa menangani full control
			// (mencegah double notif atau behavior tidak konsisten di browser)
			dataPayload["title"] = title
			dataPayload["body"] = body

			message := &messaging.Message{
				Token: token,
				// Notification: field DIHAPUS agar menjadi Data Message murni
				Data: dataPayload,
			}

			// Kirim pesan
			_, err := fcmClient.Send(ctx, message)
			if err != nil {
				log.Printf("[ERROR] Gagal kirim ke %s: %v\n", devName, err)

				// Cek apakah token sudah tidak valid (Unregistered / Invalid)
				if messaging.IsRegistrationTokenNotRegistered(err) {
					fmt.Printf("⚠️ Token invalid/expired. Menghapus dari DB: User %s / Device %s\n", userID, deviceID)

					// Hapus token dari RTDB
					// Path: admin_tokens/{userID}/{deviceID}
					deleteRef := rtdbClient.NewRef("admin_tokens").Child(userID).Child(deviceID)
					if err := deleteRef.Delete(ctx); err != nil {
						log.Printf("❌ Gagal menghapus token invalid: %v", err)
					} else {
						fmt.Printf("✅ Token berhasil dihapus.\n")
					}
				}
			} else {
				fmt.Printf("[SUKSES] Notif terkirim.\n")
			}
		}
	}
}
