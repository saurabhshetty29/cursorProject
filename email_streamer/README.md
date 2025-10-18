# Email Streamer

A FastAPI-based email streaming application that generates synthetic email data and processes it using Redis Streams.

## Features

- **Synthetic Email Generation**: Creates realistic email data using Faker
- **Redis Streams**: Uses Redis Streams for reliable message queuing
- **Real-time Dashboard**: Web interface for monitoring and control
- **Producer/Consumer Pattern**: Asynchronous email production and consumption
- **Configurable Settings**: Environment-based configuration
- **RESTful API**: FastAPI endpoints for control and monitoring

## Project Structure

```
email_streamer/
├── src/
│   ├── app.py                 # FastAPI application
│   ├── stream/
│   │   └── redis_stream.py   # Redis Stream management
│   ├── producer/
│   │   └── synthetic.py      # Synthetic email producer
│   ├── worker/
│   │   └── consumer.py       # Email consumer worker
│   └── utils/
│       ├── schemas.py        # Pydantic data models
│       └── settings.py       # Configuration management
├── public/
│   └── index.html           # Web dashboard
├── .env                     # Environment variables
├── requirements.txt         # Python dependencies
└── README.md               # This file
```

## Prerequisites

- Python 3.8+
- Redis server
- pip (Python package manager)

## Installation

1. **Clone or navigate to the project directory:**
   ```bash
   cd email_streamer
   ```

2. **Create a virtual environment:**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

4. **Start Redis server:**
   ```bash
   redis-server
   ```

5. **Configure environment variables:**
   Copy `.env` and modify as needed:
   ```bash
   cp .env.example .env
   ```

## Usage

### Starting the Application

1. **Run the FastAPI server:**
   ```bash
   cd src
   python app.py
   ```

2. **Access the dashboard:**
   Open your browser and go to `http://localhost:8000`

### API Endpoints

- `GET /` - Web dashboard
- `GET /health` - Health check
- `POST /start-streaming` - Start email production
- `POST /stop-streaming` - Stop email production
- `GET /stream-status` - Get streaming status
- `GET /stream-stats` - Get stream statistics

### Using the Dashboard

1. **Start Streaming**: Click "Start Streaming" to begin generating synthetic emails
2. **Monitor Stats**: View real-time statistics including emails sent, processing rate, etc.
3. **Stop Streaming**: Click "Stop Streaming" to halt email generation
4. **View Logs**: Monitor application logs in real-time

## Configuration

The application can be configured through environment variables in the `.env` file:

### Redis Configuration
- `REDIS_HOST`: Redis server host (default: localhost)
- `REDIS_PORT`: Redis server port (default: 6379)
- `REDIS_PASSWORD`: Redis password (optional)
- `REDIS_DB`: Redis database number (default: 0)

### Producer Settings
- `PRODUCER_BATCH_SIZE`: Number of emails per batch (default: 10)
- `PRODUCER_DELAY_SECONDS`: Delay between batches (default: 1.0)
- `PRODUCER_MAX_EMAILS`: Maximum emails to generate (optional)

### Consumer Settings
- `CONSUMER_BATCH_SIZE`: Number of messages to process per batch (default: 5)
- `CONSUMER_TIMEOUT_MS`: Timeout for reading messages (default: 1000)

## Development

### Running Tests
```bash
pytest
```

### Code Formatting
```bash
black src/
isort src/
```

### Type Checking
```bash
mypy src/
```

## Architecture

### Components

1. **FastAPI App** (`app.py`): Main application with REST API endpoints
2. **Redis Stream Manager** (`redis_stream.py`): Handles Redis Stream operations
3. **Synthetic Producer** (`synthetic.py`): Generates fake email data
4. **Consumer Worker** (`consumer.py`): Processes email messages
5. **Data Schemas** (`schemas.py`): Pydantic models for data validation
6. **Settings** (`settings.py`): Configuration management

### Data Flow

1. Producer generates synthetic email data
2. Emails are added to Redis Stream
3. Consumer reads from Redis Stream
4. Consumer processes emails (simulates sending)
5. Dashboard displays real-time statistics

## Troubleshooting

### Common Issues

1. **Redis Connection Error**: Ensure Redis server is running
2. **Import Errors**: Check that all dependencies are installed
3. **Port Already in Use**: Change the PORT in `.env` file

### Logs

Check the application logs for detailed error information. The dashboard also displays real-time logs.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## License

This project is open source and available under the MIT License.
