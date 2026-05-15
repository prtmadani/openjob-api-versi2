require('dotenv').config();

const amqp = require('amqplib');
const nodemailer = require('nodemailer');
const { Pool } = require('pg');

// ─── Database ─────────────────────────────────────────────────
const pool = new Pool({
    user: String(process.env.PGUSER || 'postgres'),
    password: String(process.env.PGPASSWORD || ''),
    database: String(process.env.PGDATABASE || 'openjob_v2'),
    host: String(process.env.PGHOST || 'localhost'),
    port: Number(process.env.PGPORT || 5432),
});

// ─── Email Transporter ────────────────────────────────────────
const transporter = nodemailer.createTransport({
    host: process.env.MAIL_HOST,
    port: Number(process.env.MAIL_PORT || 587),
    secure: false,
    auth: {
        user: process.env.MAIL_USER,
        pass: process.env.MAIL_PASSWORD,
    },
});

const QUEUE_NAME = 'applications';

// ─── Query: ambil data lengkap untuk email ────────────────────
// Kirim notifikasi ke OWNER job (bukan pelamar)
// Owner = user dengan role 'owner' yang terkait dengan perusahaan job
async function getApplicationData(applicationId) {
    const result = await pool.query(
        `SELECT
            a.id AS application_id,
            a.created_at AS apply_date,
            -- Data pelamar (applicant)
            applicant.name AS applicant_name,
            applicant.email AS applicant_email,
            -- Data job & company
            j.title AS job_title,
            c.name AS company_name,
            -- Data owner (user dengan role owner, bukan pelamar)
            job_owner.email AS owner_email,
            job_owner.name AS owner_name
         FROM applications a
         JOIN users applicant ON applicant.id = a.user_id
         JOIN jobs j ON j.id = a.job_id
         JOIN companies c ON c.id = j.company_id
         -- Cari owner: user role 'owner' yang berbeda dari pelamar
         LEFT JOIN LATERAL (
             SELECT u.email, u.name
             FROM users u
             WHERE u.role = 'owner'
               AND u.id != a.user_id
             ORDER BY u.created_at ASC
             LIMIT 1
         ) job_owner ON true
         WHERE a.id = $1`,
        [applicationId]
    );
    return result.rows[0];
}

// ─── Kirim Email ──────────────────────────────────────────────
async function sendEmailNotification(data) {
    if (!data) {
        console.log('⚠️  Data aplikasi tidak ditemukan');
        return;
    }

    if (!data.owner_email) {
        console.log(`⚠️  Owner email tidak ditemukan untuk aplikasi ${data.application_id}`);
        return;
    }

    const mailOptions = {
        from: `"OpenJob Notification" <${process.env.MAIL_USER}>`,
        to: data.owner_email,
        subject: `[OpenJob] Lamaran Baru: ${data.job_title}`,
        html: `
            <div style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto; padding: 20px;">
                <h2 style="color: #2563eb; border-bottom: 2px solid #2563eb; padding-bottom: 10px;">
                    📋 Lamaran Baru Diterima
                </h2>

                <p>Halo <strong>${data.owner_name || 'Hiring Manager'}</strong>,</p>
                <p>
                    Ada pelamar baru untuk posisi
                    <strong>${data.job_title}</strong>
                    di <strong>${data.company_name}</strong>.
                </p>

                <div style="background: #f8fafc; border-left: 4px solid #2563eb; padding: 16px; margin: 20px 0; border-radius: 4px;">
                    <h3 style="margin: 0 0 12px 0; color: #1e40af;">Detail Pelamar</h3>
                    <table style="width: 100%; border-collapse: collapse;">
                        <tr>
                            <td style="padding: 6px 0; color: #64748b; width: 140px;">Nama</td>
                            <td style="padding: 6px 0; font-weight: bold;">: ${data.applicant_name}</td>
                        </tr>
                        <tr>
                            <td style="padding: 6px 0; color: #64748b;">Email</td>
                            <td style="padding: 6px 0;">: <a href="mailto:${data.applicant_email}">${data.applicant_email}</a></td>
                        </tr>
                        <tr>
                            <td style="padding: 6px 0; color: #64748b;">Tanggal Melamar</td>
                            <td style="padding: 6px 0;">: ${new Date(data.apply_date).toLocaleString('id-ID', {
            weekday: 'long',
            year: 'numeric',
            month: 'long',
            day: 'numeric',
            hour: '2-digit',
            minute: '2-digit',
        })}</td>
                        </tr>
                    </table>
                </div>

                <p style="color: #6b7280; font-size: 14px; margin-top: 30px;">
                    Silakan login ke OpenJob untuk meninjau lamaran ini.
                </p>
                <hr style="border: none; border-top: 1px solid #e2e8f0; margin: 20px 0;">
                <p style="color: #94a3b8; font-size: 12px;">
                    Email ini dikirim otomatis oleh sistem OpenJob. Harap tidak membalas email ini.
                </p>
            </div>
        `,
    };

    await transporter.sendMail(mailOptions);
    console.log(`✅ Email terkirim ke ${data.owner_email} untuk aplikasi ${data.application_id}`);
}

// ─── Consumer Loop ────────────────────────────────────────────
async function start() {
    try {
        const url = `amqp://${process.env.RABBITMQ_USER || 'guest'}:${process.env.RABBITMQ_PASSWORD || 'guest'}@${process.env.RABBITMQ_HOST || 'localhost'}:${process.env.RABBITMQ_PORT || 5672}`;

        console.log('🔌 Menghubungkan ke RabbitMQ...');
        const conn = await amqp.connect(url);
        const channel = await conn.createChannel();

        await channel.assertQueue(QUEUE_NAME, { durable: true });
        channel.prefetch(1); // Proses 1 pesan pada satu waktu

        console.log(`✅ Consumer aktif. Menunggu pesan di queue: "${QUEUE_NAME}"`);
        console.log('   Tekan CTRL+C untuk berhenti.\n');

        channel.consume(QUEUE_NAME, async (msg) => {
            if (!msg) return;

            try {
                const payload = JSON.parse(msg.content.toString());
                console.log(`📩 Pesan diterima:`, payload);

                const data = await getApplicationData(payload.application_id);
                await sendEmailNotification(data);

                channel.ack(msg); // Konfirmasi pesan sudah diproses
            } catch (err) {
                console.error('❌ Error memproses pesan:', err.message);
                channel.nack(msg, false, false); // Buang pesan bermasalah
            }
        });

        // Auto-reconnect jika koneksi putus
        conn.on('error', (err) => {
            console.error('RabbitMQ error:', err.message);
            setTimeout(start, 5000);
        });
        conn.on('close', () => {
            console.log('🔄 Koneksi RabbitMQ terputus, mencoba ulang...');
            setTimeout(start, 5000);
        });

    } catch (err) {
        console.error('❌ Gagal terhubung ke RabbitMQ:', err.message);
        console.log('🔄 Mencoba ulang dalam 5 detik...');
        setTimeout(start, 5000);
    }
}

start();