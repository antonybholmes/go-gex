package gex

import (
	"github.com/antonybholmes/go-sys/db"
)

type (
	GexGene struct {
		GeneId     string `json:"geneId"`
		GeneSymbol string `json:"symbol"`
		Ensembl    string `json:"ensembl,omitempty"`
		Refseq     string `json:"refseq,omitempty"`
		Ncbi       string `json:"ncbi,omitempty"`
		Source     string `json:"source,omitempty"` // e.g. HUGO or MGI
		db.PublicIDEntity
	}

	Probe struct {
		// the original symbol given to the probe which
		// can be out of date
		GeneSymbol string   `json:"symbol,omitempty"`
		Gene       *GexGene `json:"gene,omitempty"`
		db.Entity
	}

	// Technology struct {
	// 	db.Entity
	// 	ExprTypes []db.Entity `json:"exprTypes"`
	// }

	NamedValue struct {
		Value string `json:"value"`
		Color string `json:"color,omitempty"`
		db.Entity
	}

	// Metadata struct {
	// 	Name  string `json:"name"`
	// 	Value string `json:"value"`
	// 	Color string `json:"color,omitempty"`
	// 	//Description string `json:"description,omitempty"`
	// }

	Dataset struct {
		Genome      *db.Entity   `json:"genome"`
		Technology  *db.Entity   `json:"technology"`
		Platform    string       `json:"platform,omitempty"`
		Institution string       `json:"institution"`
		Samples     []*Sample    `json:"samples,omitempty"`
		ExprTypes   []*db.Entity `json:"exprTypes,omitempty"`
		db.Entity
	}

	Sample struct {
		Metadata []*NamedValue `json:"metadata"`
		db.Entity
	}

	SearchResults struct {
		// we use the simpler value type for platform in search
		// results so that the value types are not repeated in
		// each search. The useful info in a search is just
		// the platform name and id

		Dataset  *db.Entity         `json:"dataset"`
		ExprType *db.Entity         `json:"type"`
		Probes   []*ExpressionProbe `json:"probes"`
	}

	// Either a probe or gene
	ExpressionProbe struct {
		Probe *Probe `json:"probe"` // distinguish between null and ""
		//Gene  *GexGene `json:"gene"`
		//Platform     *ValueType       `json:"platform"`
		//GexValue *GexValue    `json:"gexType"`
		Values []float32 `json:"values"`
	}
)

const (
	DefaultNumSamples = 500
	MaxDatasets       = 10
	MaxProbes         = 200

	GexTypeCounts = "Counts"
	GexTypeTPM    = "TPM"
	GexTypeVST    = "VST"
	GexTypeRMA    = "RMA"
)
