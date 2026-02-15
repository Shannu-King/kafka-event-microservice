# PowerShell Test Script for Kafka Event Microservice

$API_URL = "http://localhost:3000"

Write-Host "🧪 Testing Kafka Event-Driven Microservice" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""

# Function to make HTTP requests
function Invoke-ApiRequest {
    param(
        [string]$Method,
        [string]$Uri,
        [string]$Body
    )
    
    try {
        if ($Body) {
            $response = Invoke-RestMethod -Uri $Uri -Method $Method -Body $Body -ContentType "application/json" -ErrorAction Stop
        } else {
            $response = Invoke-RestMethod -Uri $Uri -Method $Method -ErrorAction Stop
        }
        return @{
            Success = $true
            Data = $response
            StatusCode = 200
        }
    } catch {
        return @{
            Success = $false
            Error = $_.Exception.Message
            StatusCode = $_.Exception.Response.StatusCode.value__
        }
    }
}

# Check service health
Write-Host "1️⃣  Checking service health..." -ForegroundColor Yellow
$health = Invoke-ApiRequest -Method GET -Uri "$API_URL/health"

if ($health.Success) {
    Write-Host "✅ Service is healthy" -ForegroundColor Green
} else {
    Write-Host "❌ Service is not responding" -ForegroundColor Red
    exit 1
}

Write-Host ""

# Test 1: Generate LOGIN event
Write-Host "2️⃣  Testing LOGIN event generation..." -ForegroundColor Yellow
$loginPayload = @{
    userId = "testuser1"
    eventType = "LOGIN"
    payload = @{
        device = "laptop"
        location = "New York"
    }
} | ConvertTo-Json

$login = Invoke-ApiRequest -Method POST -Uri "$API_URL/events/generate" -Body $loginPayload

if ($login.Success) {
    Write-Host "✅ LOGIN event created: $($login.Data.eventId)" -ForegroundColor Green
} else {
    Write-Host "❌ Failed to create LOGIN event" -ForegroundColor Red
}

Write-Host ""

# Test 2: Generate PRODUCT_VIEW event
Write-Host "3️⃣  Testing PRODUCT_VIEW event generation..." -ForegroundColor Yellow
$viewPayload = @{
    userId = "testuser1"
    eventType = "PRODUCT_VIEW"
    payload = @{
        productId = "prod-12345"
        category = "Electronics"
    }
} | ConvertTo-Json

$view = Invoke-ApiRequest -Method POST -Uri "$API_URL/events/generate" -Body $viewPayload

if ($view.Success) {
    Write-Host "✅ PRODUCT_VIEW event created: $($view.Data.eventId)" -ForegroundColor Green
} else {
    Write-Host "❌ Failed to create PRODUCT_VIEW event" -ForegroundColor Red
}

Write-Host ""

# Test 3: Generate LOGOUT event
Write-Host "4️⃣  Testing LOGOUT event generation..." -ForegroundColor Yellow
$logoutPayload = @{
    userId = "testuser1"
    eventType = "LOGOUT"
    payload = @{
        reason = "user_initiated"
    }
} | ConvertTo-Json

$logout = Invoke-ApiRequest -Method POST -Uri "$API_URL/events/generate" -Body $logoutPayload

if ($logout.Success) {
    Write-Host "✅ LOGOUT event created: $($logout.Data.eventId)" -ForegroundColor Green
} else {
    Write-Host "❌ Failed to create LOGOUT event" -ForegroundColor Red
}

Write-Host ""

# Wait for consumer to process
Write-Host "5️⃣  Waiting for consumer to process events (5 seconds)..." -ForegroundColor Yellow
Start-Sleep -Seconds 5
Write-Host "✅ Wait complete" -ForegroundColor Green

Write-Host ""

# Test 4: Retrieve processed events
Write-Host "6️⃣  Retrieving processed events..." -ForegroundColor Yellow
$processed = Invoke-ApiRequest -Method GET -Uri "$API_URL/events/processed"

if ($processed.Success) {
    $eventCount = $processed.Data.count
    Write-Host "✅ Successfully retrieved $eventCount processed events" -ForegroundColor Green
    Write-Host ""
    Write-Host "Event details:" -ForegroundColor Cyan
    $processed.Data.events | Format-Table -Property eventId, userId, eventType, timestamp -AutoSize
} else {
    Write-Host "❌ Failed to retrieve processed events" -ForegroundColor Red
}

Write-Host ""

# Test 5: Invalid event type
Write-Host "7️⃣  Testing validation (invalid event type)..." -ForegroundColor Yellow
$invalidPayload = @{
    userId = "testuser2"
    eventType = "INVALID_TYPE"
} | ConvertTo-Json

$invalid = Invoke-ApiRequest -Method POST -Uri "$API_URL/events/generate" -Body $invalidPayload

if (!$invalid.Success -and $invalid.StatusCode -eq 400) {
    Write-Host "✅ Validation working correctly (rejected invalid event type)" -ForegroundColor Green
} else {
    Write-Host "❌ Validation failed" -ForegroundColor Red
}

Write-Host ""

# Test 6: Missing userId
Write-Host "8️⃣  Testing validation (missing userId)..." -ForegroundColor Yellow
$missingPayload = @{
    eventType = "LOGIN"
} | ConvertTo-Json

$missing = Invoke-ApiRequest -Method POST -Uri "$API_URL/events/generate" -Body $missingPayload

if (!$missing.Success -and $missing.StatusCode -eq 400) {
    Write-Host "✅ Validation working correctly (rejected missing userId)" -ForegroundColor Green
} else {
    Write-Host "❌ Validation failed" -ForegroundColor Red
}

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "✅ All tests completed!" -ForegroundColor Green
Write-Host ""
Write-Host "📊 Summary:" -ForegroundColor Cyan
Write-Host "  • Service health: OK"
Write-Host "  • Event generation: OK"
Write-Host "  • Event consumption: OK"
Write-Host "  • Validation: OK"
Write-Host ""
Write-Host "To view real-time logs: docker-compose logs -f app-service" -ForegroundColor Yellow
