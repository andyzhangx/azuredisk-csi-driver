//go:build windows
// +build windows

/*
Copyright 2023 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package disk

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"k8s.io/klog/v2"
	"sigs.k8s.io/azuredisk-csi-driver/pkg/azureutils"
)

var (
	kernel32DLL = syscall.NewLazyDLL("kernel32.dll")
)

const (
	IOCTL_STORAGE_GET_DEVICE_NUMBER = 0x2D1080
	IOCTL_STORAGE_QUERY_PROPERTY    = 0x002d1400
)

var _ DiskAPI = &powerShellDiskAPI{}

type powerShellDiskAPI struct{}

func NewPowerShellDiskAPI() *powerShellDiskAPI {
	return &powerShellDiskAPI{}
}

type DiskAPI interface {
	ListDiskLocations() (map[uint32]Location, error)
	Rescan() error
	IsDiskInitialized(diskNumber uint32) (bool, error)
	InitializeDisk(diskNumber uint32) error
	BasicPartitionsExist(diskNumber uint32) (bool, error)
	CreateBasicPartition(diskNumber uint32) error
	GetDiskNumberByName(page83ID string) (uint32, error)
	GetDiskNumber(disk syscall.Handle) (uint32, error)
	GetDiskPage83ID(disk syscall.Handle) (string, error)
	GetDiskNumberWithID(page83ID string) (uint32, error)
	GetDiskNumberAndPage83ID(path string) (uint32, string, error)
	ListDiskIDs() (map[uint32]IDs, error)
	GetDiskStats(diskNumber uint32) (int64, error)
	SetDiskState(diskNumber uint32, isOnline bool) error
	GetDiskState(diskNumber uint32) (bool, error)
	PartitionDisk(diskNumber uint32) error
}

// ListDisksUsingCIM - constructs a map with the disk number as the key and the DiskLocation structure
// as the value. The DiskLocation struct has various fields like the Adapter, Bus, Target and LUNID.
func ListDisksUsingCIM() (map[uint32]Location, error) {
	// sample response
	// [{
	//    "Index":  3,
	//    "SCSILogicalUnit":  1,
	//    "SCSITargetId":  0,
	//    "SCSIPort":  1,
	//    "SCSIBus":  0
	// }, ...]
	cmd := "ConvertTo-Json @(Get-CimInstance win32_diskdrive|Where-Object { $_.Model -eq 'Virtual_Disk NVME Premium' -or $_.SCSIPort -Ne 0 }|Select Index,SCSILogicalUnit,SCSITargetId,SCSIPort,SCSIBus,PNPDeviceID)"
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to list disk location. cmd: %q, output: %q, err %v", cmd, string(out), err)
	}
	klog.V(5).Infof("ListDisksUsingCIM output: %s", string(out))

	var getCimInstance []struct {
		Index           uint32 `json:"Index"`
		SCSILogicalUnit int    `json:"SCSILogicalUnit"`
		SCSITargetId    int    `json:"SCSITargetId"`
		SCSIPort        int    `json:"SCSIPort"`
		SCSIBus         int    `json:"SCSIBus"`
		PNPDeviceID     string `json:"PNPDeviceID"`
	}
	err = json.Unmarshal(out, &getCimInstance)
	if err != nil {
		return nil, err
	}

	m := make(map[uint32]Location)
	for _, v := range getCimInstance {
		// For NVMe disks, SCSILogicalUnit is unreliable (always 0).
		// Use PNPDeviceID to extract the namespace ID and derive the LUN.
		if loc, isNVMe := getNVMeLocation(v.PNPDeviceID, int(v.Index)); isNVMe {
			if loc != nil {
				m[v.Index] = *loc
			}
			continue
		} else {
			m[v.Index] = Location{
				Adapter: strconv.Itoa(v.SCSIPort),
				Bus:     strconv.Itoa(v.SCSIBus),
				Target:  strconv.Itoa(v.SCSITargetId),
				LUNID:   strconv.Itoa(v.SCSILogicalUnit),
			}
		}
	}
	return m, nil
}

// nvmeNSIDRegex extracts the NVMe Namespace ID from the device path.
// Example path: \\?\scsi#disk&ven_nvme&prod_msft_nvme_accele#6&ca10229&0&000001#{...}
// The regex captures the digits immediately after "&0&" (e.g., "000001" = NSID 1).
var nvmeNSIDRegex = regexp.MustCompile(`&0&(\d+)(?:#|$)`)

// isNVMeDisk checks whether the given device path or PNPDeviceID indicates an NVMe disk.
func isNVMeDisk(path string) bool {
	return strings.Contains(strings.ToLower(path), "ven_nvme")
}

// getNVMeLocation returns a Location for an NVMe disk by extracting the LUN
// from the namespace ID in the device path. Returns (nil, false) if not NVMe,
// (nil, true) on parse error (logged), or (*Location, true) on success.
func getNVMeLocation(path string, diskNum int) (*Location, bool) {
	if !isNVMeDisk(path) {
		return nil, false
	}
	lunID, err := getNVMeLunFromPath(path)
	if err != nil {
		klog.V(2).Infof("skipping NVMe disk %d: %v", diskNum, err)
		return nil, true
	}
	klog.V(2).Infof("NVMe disk %d, path: %s, derived LUN: %s", diskNum, path, lunID)
	return &Location{
		Adapter: "0",
		Bus:     "0",
		Target:  "0",
		LUNID:   lunID,
	}, true
}

// getNVMeLunFromPath extracts the Azure LUN number from an NVMe disk device path.
// Azure NVMe data disks use Namespace ID = LUN + 1, so LUN = NSID - 1.
func getNVMeLunFromPath(path string) (string, error) {
	matches := nvmeNSIDRegex.FindStringSubmatch(path)
	if len(matches) < 2 {
		return "", fmt.Errorf("could not extract NVMe namespace ID from path: %s", path)
	}
	nsid, err := strconv.Atoi(matches[1])
	if err != nil {
		return "", fmt.Errorf("failed to parse NVMe namespace ID %q: %v", matches[1], err)
	}
	if nsid < 1 {
		return "", fmt.Errorf("invalid NVMe namespace ID %d from path: %s", nsid, path)
	}
	lun := nsid - 1
	return strconv.Itoa(lun), nil
}

// ListDiskLocations - constructs a map with the disk number as the key and the DiskLocation structure
// as the value. The DiskLocation struct has various fields like the Adapter, Bus, Target and LUNID.
func (*powerShellDiskAPI) ListDiskLocations() (map[uint32]Location, error) {
	// sample response
	// [{
	//    "number":  0,
	//    "location":  "PCI Slot 3 : Adapter 0 : Port 0 : Target 1 : LUN 0"
	// }, ...]
	// For NVMe disks, Location is "Integrated : Bus X : Device 0 : Function 0 : Adapter 0"
	// and does not contain LUN info. We use the Path field to extract the namespace ID.
	cmd := "ConvertTo-Json @(Get-Disk | select Number, Location, Path, PartitionStyle)"
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to list disk location. cmd: %q, output: %q, err %v", cmd, string(out), err)
	}
	klog.V(5).Infof("ListDiskLocations output: %s", string(out))

	var getDisk []map[string]interface{}
	err = json.Unmarshal(out, &getDisk)
	if err != nil {
		return nil, err
	}

	m := make(map[uint32]Location)
	for _, v := range getDisk {
		str := v["Location"].(string)
		num := v["Number"].(float64)
		partitionStyle := v["PartitionStyle"].(string)
		if strings.EqualFold(partitionStyle, "MBR") {
			klog.V(2).Infof("skipping MBR disk, number: %d, location: %s", int(num), str)
			continue
		}

		// Check if this is an NVMe disk by examining the Path field
		diskPath, _ := v["Path"].(string)
		if loc, isNVMe := getNVMeLocation(diskPath, int(num)); isNVMe {
			if loc != nil {
				m[uint32(num)] = *loc
			}
			continue
		}

		if d, ok := parseDiskLocation(uint32(num), str); ok {
			m[uint32(num)] = d
		}
	}
	return m, nil
}

func (*powerShellDiskAPI) Rescan() error {
	cmd := "Update-HostStorageCache"
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return fmt.Errorf("error updating host storage cache output: %q, err: %v", string(out), err)
	}
	return nil
}

func (*powerShellDiskAPI) IsDiskInitialized(diskNumber uint32) (bool, error) {
	cmd := fmt.Sprintf("Get-Disk -Number %d | Where partitionstyle -eq 'raw'", diskNumber)
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return false, fmt.Errorf("error checking initialized status of disk %d: %v, %v", diskNumber, out, err)
	}
	if len(out) == 0 {
		// disks with raw initialization not detected
		return true, nil
	}
	return false, nil
}

func (*powerShellDiskAPI) InitializeDisk(diskNumber uint32) error {
	cmd := fmt.Sprintf("Initialize-Disk -Number %d -PartitionStyle GPT", diskNumber)
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return fmt.Errorf("error initializing disk %d: %v, %v", diskNumber, string(out), err)
	}
	return nil
}

func (*powerShellDiskAPI) BasicPartitionsExist(diskNumber uint32) (bool, error) {
	cmd := fmt.Sprintf("Get-Partition | Where DiskNumber -eq %d | Where Type -ne Reserved", diskNumber)
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return false, fmt.Errorf("error checking presence of partitions on disk %d: %v, %v", diskNumber, out, err)
	}
	if len(out) > 0 {
		// disk has partitions in it
		return true, nil
	}
	return false, nil
}

func (*powerShellDiskAPI) CreateBasicPartition(diskNumber uint32) error {
	cmd := fmt.Sprintf("New-Partition -DiskNumber %d -UseMaximumSize", diskNumber)
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return fmt.Errorf("error creating partition on disk %d: %v, %v", diskNumber, out, err)
	}
	return nil
}

func (p *powerShellDiskAPI) GetDiskNumberByName(page83ID string) (uint32, error) {
	return p.GetDiskNumberWithID(page83ID)
}

func (*powerShellDiskAPI) GetDiskNumber(disk syscall.Handle) (uint32, error) {
	var bytes uint32
	devNum := StorageDeviceNumber{}
	buflen := uint32(unsafe.Sizeof(devNum.DeviceType)) + uint32(unsafe.Sizeof(devNum.DeviceNumber)) + uint32(unsafe.Sizeof(devNum.PartitionNumber))

	err := syscall.DeviceIoControl(disk, IOCTL_STORAGE_GET_DEVICE_NUMBER, nil, 0, (*byte)(unsafe.Pointer(&devNum)), buflen, &bytes, nil)

	return devNum.DeviceNumber, err
}

func (*powerShellDiskAPI) GetDiskPage83ID(disk syscall.Handle) (string, error) {
	query := StoragePropertyQuery{}

	bufferSize := uint32(4 * 1024)
	buffer := make([]byte, 4*1024)
	var size uint32
	var n uint32
	var m uint16

	query.QueryType = PropertyStandardQuery
	query.PropertyID = StorageDeviceIDProperty

	querySize := uint32(unsafe.Sizeof(query.PropertyID)) + uint32(unsafe.Sizeof(query.QueryType)) + uint32(unsafe.Sizeof(query.Byte))
	querySize = uint32(unsafe.Sizeof(query))
	err := syscall.DeviceIoControl(disk, IOCTL_STORAGE_QUERY_PROPERTY, (*byte)(unsafe.Pointer(&query)), querySize, (*byte)(unsafe.Pointer(&buffer[0])), bufferSize, &size, nil)
	if err != nil {
		return "", fmt.Errorf("IOCTL_STORAGE_QUERY_PROPERTY failed: %v", err)
	}

	devIDDesc := (*StorageDeviceIDDescriptor)(unsafe.Pointer(&buffer[0]))

	pID := (*StorageIdentifier)(unsafe.Pointer(&devIDDesc.Identifiers[0]))

	page83ID := []byte{}
	byteSize := unsafe.Sizeof(byte(0))
	for n = 0; n < devIDDesc.NumberOfIdentifiers; n++ {
		if pID.Association == StorageIDAssocDevice && (pID.CodeSet == StorageIDCodeSetBinary || pID.CodeSet == StorageIDCodeSetASCII) {
			for m = 0; m < pID.IdentifierSize; m++ {
				page83ID = append(page83ID, *(*byte)(unsafe.Pointer(uintptr(unsafe.Pointer(&pID.Identifier[0])) + byteSize*uintptr(m))))
			}

			if pID.CodeSet == StorageIDCodeSetASCII {
				return string(page83ID), nil
			} else if pID.CodeSet == StorageIDCodeSetBinary {
				return hex.EncodeToString(page83ID), nil
			}
		}
		pID = (*StorageIdentifier)(unsafe.Pointer(uintptr(unsafe.Pointer(pID)) + byteSize*uintptr(pID.NextOffset)))
	}
	return "", nil
}

func (p *powerShellDiskAPI) GetDiskNumberWithID(page83ID string) (uint32, error) {
	cmd := "ConvertTo-Json @(Get-Disk | Select Path)"
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return 0, fmt.Errorf("Could not query disk paths")
	}

	outString := string(out)
	disks := []Disk{}
	err = json.Unmarshal([]byte(outString), &disks)
	if err != nil {
		return 0, err
	}

	for i := range disks {
		diskNumber, diskPage83ID, err := p.GetDiskNumberAndPage83ID(disks[i].Path)
		if err != nil {
			return 0, err
		}

		if diskPage83ID == page83ID {
			return diskNumber, nil
		}
	}

	return 0, fmt.Errorf("Could not find disk with Page83 ID %s", page83ID)
}

func (p *powerShellDiskAPI) GetDiskNumberAndPage83ID(path string) (uint32, string, error) {
	h, err := syscall.Open(path, syscall.O_RDONLY, 0)
	if err != nil {
		return 0, "", err
	}
	defer syscall.Close(h)

	diskNumber, err := p.GetDiskNumber(h)
	if err != nil {
		return 0, "", err
	}

	page83ID, err := p.GetDiskPage83ID(h)
	if err != nil {
		return 0, "", err
	}

	return diskNumber, page83ID, nil
}

// ListDiskIDs - constructs a map with the disk number as the key and the DiskID structure
// as the value. The DiskID struct has a field for the page83 ID.
func (p *powerShellDiskAPI) ListDiskIDs() (map[uint32]IDs, error) {
	// sample response
	// [
	// {
	//     "Path":  "\\\\?\\scsi#disk\u0026ven_google\u0026prod_persistentdisk#4\u002621cb0360\u00260\u0026000100#{53f56307-b6bf-11d0-94f2-00a0c91efb8b}",
	//     "SerialNumber":  "                    "
	// },
	// {
	//     "Path":  "\\\\?\\scsi#disk\u0026ven_msft\u0026prod_virtual_disk#2\u00261f4adffe\u00260\u0026000001#{53f56307-b6bf-11d0-94f2-00a0c91efb8b}",
	//     "SerialNumber":  null
	// }, ]
	out, err := azureutils.RunPowershellCmd("ConvertTo-Json @(Get-Disk | Select Path, SerialNumber)")
	if err != nil {
		return nil, fmt.Errorf("Could not query disk paths")
	}

	outString := string(out)
	disks := []Disk{}
	err = json.Unmarshal([]byte(outString), &disks)
	if err != nil {
		return nil, err
	}

	m := make(map[uint32]IDs)

	for i := range disks {
		diskNumber, page83, err := p.GetDiskNumberAndPage83ID(disks[i].Path)
		if err != nil {
			return nil, err
		}

		m[diskNumber] = IDs{
			Page83:       page83,
			SerialNumber: disks[i].SerialNumber,
		}
	}

	return m, nil
}

func (*powerShellDiskAPI) GetDiskStats(diskNumber uint32) (int64, error) {
	cmd := fmt.Sprintf("(Get-Disk -Number %d).Size", diskNumber)
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil || len(out) == 0 {
		return -1, fmt.Errorf("error getting size of disk. cmd: %s, output: %s, error: %v", cmd, string(out), err)
	}

	reg, err := regexp.Compile("[^0-9]+")
	if err != nil {
		return -1, fmt.Errorf("error compiling regex. err: %v", err)
	}
	diskSizeOutput := reg.ReplaceAllString(string(out), "")

	diskSize, err := strconv.ParseInt(diskSizeOutput, 10, 64)

	if err != nil {
		return -1, fmt.Errorf("error parsing size of disk. cmd: %s, output: %s, error: %v", cmd, diskSizeOutput, err)
	}

	return diskSize, nil
}

func (*powerShellDiskAPI) SetDiskState(diskNumber uint32, isOnline bool) error {
	cmd := fmt.Sprintf("Set-Disk -Number %d -IsOffline $%t;Set-Disk -Number %d -IsReadOnly $false", diskNumber, !isOnline, diskNumber)
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return fmt.Errorf("error setting disk attach state. cmd: %s, output: %s, error: %v", cmd, string(out), err)
	}

	return nil
}

func (*powerShellDiskAPI) GetDiskState(diskNumber uint32) (bool, error) {
	cmd := fmt.Sprintf("(Get-Disk -Number %d) | Select-Object -ExpandProperty IsOffline", diskNumber)
	out, err := azureutils.RunPowershellCmd(cmd)
	if err != nil {
		return false, fmt.Errorf("error getting disk state. cmd: %s, output: %s, error: %v", cmd, string(out), err)
	}

	sout := strings.TrimSpace(string(out))
	isOffline, err := strconv.ParseBool(sout)
	if err != nil {
		return false, fmt.Errorf("error parsing disk state. output: %s, error: %v", sout, err)
	}

	return !isOffline, nil
}

func (p *powerShellDiskAPI) PartitionDisk(diskNumber uint32) error {
	klog.V(6).Infof("Request: PartitionDisk with diskNumber=%d", diskNumber)

	initialized, err := p.IsDiskInitialized(diskNumber)
	if err != nil {
		klog.Errorf("IsDiskInitialized failed: %v", err)
		return err
	}
	if !initialized {
		klog.V(4).Infof("Initializing disk %d", diskNumber)
		err = p.InitializeDisk(diskNumber)
		if err != nil {
			klog.Errorf("failed InitializeDisk %v", err)
			return err
		}
	} else {
		klog.V(4).Infof("Disk %d already initialized", diskNumber)
	}

	klog.V(6).Infof("Checking if disk %d has basic partitions", diskNumber)
	partitioned, err := p.BasicPartitionsExist(diskNumber)
	if err != nil {
		klog.Errorf("failed check BasicPartitionsExist %v", err)
		return err
	}
	if !partitioned {
		klog.V(4).Infof("Creating basic partition on disk %d", diskNumber)
		err = p.CreateBasicPartition(diskNumber)
		if err != nil {
			klog.Errorf("failed CreateBasicPartition %v", err)
			return err
		}
	} else {
		klog.V(4).Infof("Disk %d already partitioned", diskNumber)
	}
	return nil
}
