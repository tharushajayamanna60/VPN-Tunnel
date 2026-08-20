package main

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const upnpDiscoveryAddress = "239.255.255.250:1900"

type upnpService struct {
	ServiceType string `xml:"serviceType"`
	ControlURL  string `xml:"controlURL"`
}

type upnpDevice struct {
	Services []upnpService `xml:"serviceList>service"`
	Devices  []upnpDevice  `xml:"deviceList>device"`
}

type upnpDescription struct {
	URLBase string     `xml:"URLBase"`
	Device  upnpDevice `xml:"device"`
}

type upnpAddressResponse struct {
	ExternalIPAddress string `xml:"Body>GetExternalIPAddressResponse>NewExternalIPAddress"`
}

// detectPublicIPv4 uses the requested public endpoint first and falls back to
// the local UPnP gateway when the endpoint is unavailable.
func detectPublicIPv4() (string, error) {
	if address, err := detectPublicIPv4HTTP(); err == nil {
		return address, nil
	}
	return detectPublicIPv4UPnP()
}

func detectPublicIPv4HTTP() (string, error) {
	client := &http.Client{Timeout: 5 * time.Second}
	request, err := http.NewRequest(http.MethodGet, "https://ifconfig.me/ip", nil)
	if err != nil {
		return "", err
	}
	request.Header.Set("User-Agent", "nova-tunnel/1.0")
	response, err := client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return "", fmt.Errorf("public IP service returned HTTP %s", response.Status)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 128))
	if err != nil {
		return "", err
	}
	address := net.ParseIP(strings.TrimSpace(string(body)))
	if address == nil || address.To4() == nil {
		return "", fmt.Errorf("public IP service returned an invalid IPv4 address")
	}
	return address.To4().String(), nil
}

func detectPublicIPv4UPnP() (string, error) {
	connection, err := net.ListenUDP("udp4", nil)
	if err != nil {
		return "", err
	}
	defer connection.Close()

	request := "M-SEARCH * HTTP/1.1\r\n" +
		"HOST: " + upnpDiscoveryAddress + "\r\n" +
		"MAN: \"ssdp:discover\"\r\n" +
		"MX: 1\r\n" +
		"ST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n"
	if _, err := connection.WriteToUDP([]byte(request), &net.UDPAddr{IP: net.ParseIP("239.255.255.250"), Port: 1900}); err != nil {
		return "", err
	}

	deadline := time.Now().Add(2 * time.Second)
	_ = connection.SetReadDeadline(deadline)
	buffer := make([]byte, 8192)
	for time.Now().Before(deadline) {
		n, _, err := connection.ReadFromUDP(buffer)
		if err != nil {
			break
		}
		location := ssdpHeader(string(buffer[:n]), "location")
		if location == "" {
			continue
		}
		if address, err := publicAddressFromGateway(location); err == nil {
			return address, nil
		}
	}
	return "", fmt.Errorf("no UPnP Internet gateway responded")
}

func ssdpHeader(response, wanted string) string {
	for _, line := range strings.Split(response, "\n") {
		parts := strings.SplitN(line, ":", 2)
		if len(parts) == 2 && strings.EqualFold(strings.TrimSpace(parts[0]), wanted) {
			return strings.TrimSpace(parts[1])
		}
	}
	return ""
}

func publicAddressFromGateway(location string) (string, error) {
	parsedLocation, err := url.Parse(location)
	if err != nil {
		return "", err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	request, err := http.NewRequest(http.MethodGet, parsedLocation.String(), nil)
	if err != nil {
		return "", err
	}
	response, err := client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 512*1024))
	if err != nil {
		return "", err
	}
	var description upnpDescription
	if err := xml.Unmarshal(body, &description); err != nil {
		return "", err
	}
	baseURL := parsedLocation
	if description.URLBase != "" {
		baseURL, err = url.Parse(description.URLBase)
		if err != nil {
			return "", err
		}
	}
	service, ok := findWANService(description.Device)
	if !ok {
		return "", fmt.Errorf("gateway has no WAN IP connection service")
	}
	controlURL, err := baseURL.Parse(service.ControlURL)
	if err != nil {
		return "", err
	}

	soap := []byte(`<?xml version="1.0"?>` +
		`<s:Envelope s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/" xmlns:s="http://schemas.xmlsoap.org/soap/envelope/">` +
		`<s:Body><u:GetExternalIPAddress xmlns:u="` + service.ServiceType + `"/></s:Body></s:Envelope>`)
	soapRequest, err := http.NewRequest(http.MethodPost, controlURL.String(), bytes.NewReader(soap))
	if err != nil {
		return "", err
	}
	soapRequest.Header.Set("Content-Type", `text/xml; charset="utf-8"`)
	soapRequest.Header.Set("SOAPAction", strconv.Quote(service.ServiceType+"#GetExternalIPAddress"))
	soapResponse, err := client.Do(soapRequest)
	if err != nil {
		return "", err
	}
	defer soapResponse.Body.Close()
	soapBody, err := io.ReadAll(io.LimitReader(soapResponse.Body, 64*1024))
	if err != nil {
		return "", err
	}
	var address upnpAddressResponse
	if err := xml.Unmarshal(soapBody, &address); err != nil {
		return "", err
	}
	parsedAddress := net.ParseIP(strings.TrimSpace(address.ExternalIPAddress))
	if parsedAddress == nil || parsedAddress.To4() == nil {
		return "", fmt.Errorf("gateway returned no public IPv4")
	}
	return parsedAddress.To4().String(), nil
}

func findWANService(device upnpDevice) (upnpService, bool) {
	for _, service := range device.Services {
		if strings.Contains(service.ServiceType, "WANIPConnection") || strings.Contains(service.ServiceType, "WANPPPConnection") {
			return service, true
		}
	}
	for _, child := range device.Devices {
		if service, ok := findWANService(child); ok {
			return service, true
		}
	}
	return upnpService{}, false
}