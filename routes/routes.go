package routes

import (
	"errors"

	"github.com/antonybholmes/go-gex"
	"github.com/antonybholmes/go-gex/gexdb"
	"github.com/antonybholmes/go-sys/log"
	"github.com/antonybholmes/go-users/middleware"
	"github.com/antonybholmes/go-users/token"
	"github.com/antonybholmes/go-web"
	webquery "github.com/antonybholmes/go-web/query"
	"github.com/gin-gonic/gin"
)

type GexParams struct {
	//Genome     string   `json:"genome"`
	//Technology string   `json:"technology"`
	//ExprType   string   `json:"type"` // use pointer so we can check for nil
	Genes    []string `json:"genes"`
	Datasets []string `json:"datasets"`
}

func parseParamsFromPost(c *gin.Context) (*GexParams, error) {

	var params GexParams

	err := c.Bind(&params)

	if err != nil {
		return nil, err
	}

	return &params, nil
}

func GenomesRoute(c *gin.Context) {

	types, err := gexdb.Instance().Genomes()

	if err != nil {
		c.Error(err)
		return
	}

	web.MakeDataResp(c, "", types)
}

func TechnologiesRoute(c *gin.Context) {

	technologies, err := gexdb.Instance().Technologies() //gexdbcache.Technologies()

	if err != nil {
		c.Error(err)
		return
	}

	web.MakeDataResp(c, "", technologies)
}

// func ExprTypesRoute(c *gin.Context) {
// 	middleware.JwtUserWithPermissionsRoute(c, func(c *gin.Context, isAdmin bool, user *auth.AuthUserJwtClaims) {

// 		params, err := parseParamsFromPost(c)

// 		if err != nil {
// 			c.Error(err)
// 			return
// 		}

// 		exprTypes, err := gexdb.ExprTypes(params.Datasets, isAdmin, user.Permissions)

// 		if err != nil {
// 			c.Error(err)
// 			return
// 		}

// 		web.MakeDataResp(c, "", exprTypes)
// 	})
// }

func DatasetsRoute(c *gin.Context) {
	middleware.JwtUserWithPermissionsRoute(c, func(c *gin.Context, isAdmin bool, user *token.AuthUserJwtClaims) {

		genome := c.Query("genome")
		technology := c.Query("technology")

		datasets, err := gexdb.Instance().Datasets(genome, technology, user.Permissions, isAdmin)

		if err != nil {
			c.Error(err)
			return
		}

		web.MakeDataResp(c, "", datasets)
	})
}

func ExpressionRoute(c *gin.Context) {
	middleware.JwtUserWithPermissionsRoute(c, func(c *gin.Context, isAdmin bool, user *token.AuthUserJwtClaims) {
		//genome := c.Query("genome")
		//technology := c.Query("technology")

		t, err := webquery.LowerCaseParam(c, "type")

		if err != nil {
			c.Error(err)
			return
		}

		params, err := parseParamsFromPost(c)

		if err != nil {
			c.Error(err)
			return
		}

		log.Debug().Msgf("expression search: type=%s, datasets=%v, genes=%v", t, params.Datasets, params.Genes)

		// we enforce the expr type so that if multiple datasets are provided
		// they must all be of the same type so that we do not
		// mix microarray and rna-seq searches together for example
		if t == "" {
			web.BadReqResp(c, errors.New("expr type is required"))
			return
		}

		results := make([]*gex.SearchResults, 0, len(params.Datasets))

		// find the expression type desired
		exprType, err := gexdb.Instance().ExprType(t)

		if err != nil {
			web.BadReqResp(c, errors.New("invalid expr type"))
			return
		}

		// determin genome and technology from first dataset
		genome, technology, err := gexdb.Instance().GenomeTechnology(params.Datasets[0])

		if err != nil {
			log.Debug().Msgf("not able to determine genome/technology from dataset: %v", err)
			web.BadReqResp(c, errors.New("invalid geneome/technology"))
			return
		}

		// match the genes to probes using either probe or gene ids
		probes, err := gexdb.Instance().FindProbes(genome, technology, params.Genes)

		if err != nil {
			web.BadReqResp(c, errors.New("invalid genes"))
			return
		}

		// search each dataset and gene in order user specified
		for _, datasetId := range params.Datasets {
			ret, err := gexdb.Instance().Expression(datasetId, exprType, probes, isAdmin, user.Permissions)

			// if there is an error accessing a dataset, we skip it and continue with the others
			if err != nil {
				log.Debug().Msgf("not able to access dataset: %s %v", datasetId, err)
				continue
			}

			results = append(results, ret)
		}

		// at a minimum the dataset id will contain the technology
		// we can use this to determine which search function to call
		// e.g. "FindMicroarrayValues" or "FindSeqValues", other
		// info could be added later
		// if params.ExprType == "Microarray" {
		// 	// microarray
		// 	for _, datasetId := range params.Datasets {
		// 		ret, err := gexdb.FindMicroarrayValues(datasetId, params.ExprType, params.Genes, isAdmin, user.Permissions)

		// 		if err != nil {
		// 			c.Error(err)
		// 			return
		// 		}

		// 		results = append(results, ret)
		// 	}
		// } else {
		// 	for _, datasetId := range params.Datasets {
		// 		ret, err := gexdb.FindSeqValues(datasetId, params.ExprType, params.Genes, isAdmin, user.Permissions)

		// 		if err != nil {
		// 			c.Error(err)
		// 			return
		// 		}

		// 		results = append(results, ret)
		// 	}
		// }

		web.MakeDataResp(c, "", results)
	})
}
